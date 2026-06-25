"""Configuration management for NetPulse AI."""

import os
from dataclasses import dataclass, field


@dataclass
class KafkaConfig:
    bootstrap_servers: str = field(
        default_factory=lambda: os.getenv("CONFLUENT_BOOTSTRAP_SERVERS", "localhost:9092")
    )
    api_key: str = field(default_factory=lambda: os.getenv("CONFLUENT_API_KEY", ""))
    api_secret: str = field(default_factory=lambda: os.getenv("CONFLUENT_API_SECRET", ""))
    schema_registry_url: str = field(
        default_factory=lambda: os.getenv("SCHEMA_REGISTRY_URL", "http://localhost:8081")
    )
    sr_api_key: str = field(default_factory=lambda: os.getenv("SCHEMA_REGISTRY_API_KEY", ""))
    sr_api_secret: str = field(
        default_factory=lambda: os.getenv("SCHEMA_REGISTRY_API_SECRET", "")
    )

    @property
    def producer_config(self) -> dict:
        config = {"bootstrap.servers": self.bootstrap_servers}
        if self.api_key:
            config.update({
                "security.protocol": "SASL_SSL",
                "sasl.mechanisms": "PLAIN",
                "sasl.username": self.api_key,
                "sasl.password": self.api_secret,
            })
        return config

    @property
    def schema_registry_config(self) -> dict:
        config = {"url": self.schema_registry_url}
        if self.sr_api_key:
            config.update({
                "basic.auth.user.info": f"{self.sr_api_key}:{self.sr_api_secret}"
            })
        return config


@dataclass
class TopicConfig:
    y1564_results: str = "oam.y1564.results"
    twamp_measurements: str = "oam.twamp.measurements"
    cfm_events: str = "oam.cfm.events"
    sla_predictions: str = "oam.sla.predictions"
    anomaly_alerts: str = "oam.anomaly.alerts"


@dataclass
class SimulatorConfig:
    num_services: int = 5
    streams_per_service: int = 3
    twamp_sessions: int = 10
    cfm_domains: int = 3
    produce_interval_sec: float = 1.0
    anomaly_probability: float = 0.05
    degradation_duration_sec: int = 300


KAFKA = KafkaConfig()
TOPICS = TopicConfig()
SIMULATOR = SimulatorConfig()
