"""
Cloud Producer — Sends flat JSON messages to Confluent Cloud.

Produces data matching the Flink SQL schema (flat fields, not nested)
to the quality.measurements topic on Confluent Cloud.
"""

import json
import os
import random
import sys
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path

from dotenv import load_dotenv

env_path = Path(__file__).parent.parent / ".env"
load_dotenv(env_path)

from confluent_kafka import Producer


BOOTSTRAP = os.getenv("CONFLUENT_BOOTSTRAP_SERVERS")
API_KEY = os.getenv("CONFLUENT_API_KEY")
API_SECRET = os.getenv("CONFLUENT_API_SECRET")

TOPIC = "quality.measurements"

SERVICE_PROFILES = [
    {"service_id": "ACME-100M", "service_type": "Premium", "promised_speed": 100.0, "max_delay": 5.0, "max_jitter": 1.0, "max_loss": 0.1},
    {"service_id": "GLOBEX-500M", "service_type": "Enterprise", "promised_speed": 500.0, "max_delay": 3.0, "max_jitter": 0.5, "max_loss": 0.05},
    {"service_id": "INITECH-50M", "service_type": "Standard", "promised_speed": 50.0, "max_delay": 10.0, "max_jitter": 2.0, "max_loss": 0.5},
    {"service_id": "WAYNE-1G", "service_type": "Premium", "promised_speed": 1000.0, "max_delay": 2.0, "max_jitter": 0.3, "max_loss": 0.01},
    {"service_id": "STARK-200M", "service_type": "Enterprise", "promised_speed": 200.0, "max_delay": 4.0, "max_jitter": 0.8, "max_loss": 0.1},
]

delivery_count = 0
error_count = 0


def delivery_callback(err, msg):
    global delivery_count, error_count
    if err:
        error_count += 1
        print(f"  FAIL: {err}")
    else:
        delivery_count += 1


def generate_message(profile, stream_id, tick):
    """Generate a flat JSON message matching the Flink SQL schema."""
    is_degrading = random.random() < 0.15
    is_critical = random.random() < 0.05

    if is_critical:
        speed_factor, delay_factor = 0.4, 3.0
    elif is_degrading:
        speed_factor, delay_factor = 0.7, 1.8
    else:
        speed_factor, delay_factor = random.uniform(0.9, 1.02), random.uniform(0.3, 1.0)

    speed = round(profile["promised_speed"] * speed_factor * random.uniform(0.95, 1.05), 2)
    delay = round(profile["max_delay"] * delay_factor * random.uniform(0.8, 1.2), 2)
    jitter = round(profile["max_jitter"] * delay_factor * random.uniform(0.5, 1.5), 2)
    loss = round(min(profile["max_loss"] * delay_factor * random.uniform(0.5, 2.0), 5.0), 4)
    uptime = round(max(100.0 - loss * 10, 90.0), 2)

    sla_pass = "PASS"
    if delay > profile["max_delay"] or loss > profile["max_loss"] or speed < profile["promised_speed"] * 0.9:
        sla_pass = "FAIL"

    if is_critical:
        health = "CRITICAL"
    elif is_degrading:
        health = "DEGRADING"
    else:
        health = "NORMAL"

    return {
        "measurement_id": str(uuid.uuid4())[:12],
        "timestamp": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z",
        "service_id": profile["service_id"],
        "service_type": profile["service_type"],
        "stream_id": stream_id,
        "speed_mbps": speed,
        "packet_loss_pct": loss,
        "delay_ms": delay,
        "jitter_ms": jitter,
        "uptime_pct": uptime,
        "sla_pass": sla_pass,
        "promised_speed_mbps": profile["promised_speed"],
        "max_allowed_delay_ms": profile["max_delay"],
        "max_allowed_jitter_ms": profile["max_jitter"],
        "max_allowed_loss_pct": profile["max_loss"],
        "test_phase": random.choice(["SERVICE_CONFIG", "PERFORMANCE"]),
        "service_health": health,
    }


def main():
    if not BOOTSTRAP or not API_KEY:
        print("ERROR: Missing CONFLUENT_BOOTSTRAP_SERVERS or CONFLUENT_API_KEY in .env")
        sys.exit(1)

    producer = Producer({
        "bootstrap.servers": BOOTSTRAP,
        "security.protocol": "SASL_SSL",
        "sasl.mechanisms": "PLAIN",
        "sasl.username": API_KEY,
        "sasl.password": API_SECRET,
        "acks": "all",
    })

    total_messages = 100
    print(f"NetPulse AI — Cloud Producer")
    print(f"  Target: {BOOTSTRAP}")
    print(f"  Topic:  {TOPIC}")
    print(f"  Sending {total_messages} messages across {len(SERVICE_PROFILES)} services...")
    print()

    sent = 0
    for tick in range(total_messages // (len(SERVICE_PROFILES) * 3) + 1):
        for profile in SERVICE_PROFILES:
            for stream_id in range(1, 4):
                if sent >= total_messages:
                    break
                msg = generate_message(profile, stream_id, tick)
                producer.produce(
                    topic=TOPIC,
                    key=msg["service_id"].encode("utf-8"),
                    value=json.dumps(msg).encode("utf-8"),
                    callback=delivery_callback,
                )
                sent += 1
                producer.poll(0)
                if sent % 15 == 0:
                    producer.flush(timeout=30.0)
                    print(f"  Sent {sent}/{total_messages}  delivered={delivery_count}  "
                          f"(last: {msg['service_id']} stream-{msg['stream_id']} "
                          f"delay={msg['delay_ms']}ms health={msg['service_health']})")
            if sent >= total_messages:
                break
        if sent >= total_messages:
            break
        time.sleep(0.3)

    print(f"\n  Final flush (60s timeout)...")
    producer.flush(timeout=60.0)
    print(f"  Done! Delivered: {delivery_count}, Errors: {error_count}")


if __name__ == "__main__":
    main()
