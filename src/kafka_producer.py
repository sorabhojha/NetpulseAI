"""
Kafka Producer with Schema Registry integration.

Produces OAM events to Confluent Kafka topics with Avro serialization
and automatic schema evolution via Schema Registry.
"""

import json
import os
from pathlib import Path

from confluent_kafka import Producer
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroSerializer
from confluent_kafka.serialization import (
    MessageField,
    SerializationContext,
    StringSerializer,
)

from config import KAFKA, TOPICS

SCHEMA_DIR = Path(__file__).parent.parent / "schemas"


class OamKafkaProducer:
    """Kafka producer with Avro serialization for OAM events."""

    def __init__(self, use_cloud: bool = False):
        self.use_cloud = use_cloud
        self._producer = Producer(KAFKA.producer_config)
        self._key_serializer = StringSerializer("utf_8")

        sr_client = SchemaRegistryClient(KAFKA.schema_registry_config)
        self._serializers = self._register_schemas(sr_client)
        self._delivery_count = 0

    def _register_schemas(self, sr_client: SchemaRegistryClient) -> dict:
        """Load Avro schemas and create serializers for each topic."""
        schema_map = {
            TOPICS.y1564_results: "y1564_result.avsc",
            TOPICS.twamp_measurements: "twamp_measurement.avsc",
            TOPICS.cfm_events: "cfm_event.avsc",
        }

        serializers = {}
        for topic, schema_file in schema_map.items():
            schema_path = SCHEMA_DIR / schema_file
            if schema_path.exists():
                schema_str = schema_path.read_text()
                serializers[topic] = AvroSerializer(
                    sr_client, schema_str, lambda obj, ctx: obj
                )
            else:
                serializers[topic] = None

        return serializers

    def _delivery_callback(self, err, msg):
        """Called once per produced message to indicate delivery result."""
        if err is not None:
            print(f"  [ERROR] Delivery failed: {err}")
        else:
            self._delivery_count += 1

    def produce(self, topic: str, record: dict):
        """Produce a record to the specified topic."""
        key = record.get("service_id") or record.get("session_id") or record.get("event_id", "")

        serializer = self._serializers.get(topic)
        if serializer:
            ctx = SerializationContext(topic, MessageField.VALUE)
            value = serializer(record, ctx)
        else:
            value = json.dumps(record).encode("utf-8")

        self._producer.produce(
            topic=topic,
            key=self._key_serializer(key),
            value=value,
            callback=self._delivery_callback,
        )
        self._producer.poll(0)

    def flush(self, timeout: float = 10.0):
        """Flush all pending messages."""
        remaining = self._producer.flush(timeout)
        if remaining > 0:
            print(f"  [WARN] {remaining} messages still in queue after flush")
        print(f"  [INFO] Total delivered: {self._delivery_count}")
