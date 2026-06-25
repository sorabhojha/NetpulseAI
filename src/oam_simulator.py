"""
OAM Data Simulator — Generates realistic network OAM test streams.

Produces synthetic data based on public standards:
- ITU-T Y.1564 Service Activation Test results
- RFC 5357 TWAMP two-way delay measurements
- IEEE 802.1ag CFM connectivity events

Data patterns include:
- Normal steady-state with natural jitter
- Gradual degradation (simulates fiber aging, congestion)
- Sudden spikes (simulates route flaps, micro-loops)
- Recovery patterns
"""

import json
import math
import random
import time
import uuid
from datetime import datetime, timezone
from typing import Generator

import click
from rich.console import Console
from rich.live import Live
from rich.table import Table

from config import SIMULATOR, TOPICS
from kafka_producer import OamKafkaProducer

console = Console()


class ServiceProfile:
    """Represents a network service with baseline OAM characteristics."""

    def __init__(self, service_id: str, service_type: str):
        self.service_id = service_id
        self.service_type = service_type
        self.baseline_latency_us = random.uniform(200, 2000)
        self.baseline_jitter_us = random.uniform(10, 100)
        self.baseline_throughput_kbps = random.uniform(50000, 1000000)
        self.baseline_loss_ratio = random.uniform(0.0, 0.001)
        self.sla_max_latency_us = self.baseline_latency_us * 3
        self.sla_max_jitter_us = self.baseline_jitter_us * 5
        self.sla_max_loss_ratio = 0.01
        self.state = "NORMAL"
        self.degradation_start = None
        self.degradation_factor = 1.0


class OamSimulator:
    """Generates realistic OAM measurement streams with anomaly injection."""

    def __init__(self):
        self.services = self._create_services()
        self.tick = 0

    def _create_services(self) -> list[ServiceProfile]:
        service_types = ["ELINE", "ELAN", "EVPN", "VPLS", "IPVPN"]
        services = []
        for i in range(SIMULATOR.num_services):
            svc = ServiceProfile(
                service_id=f"SVC-{i+1:03d}",
                service_type=random.choice(service_types),
            )
            services.append(svc)
        return services

    def _maybe_inject_anomaly(self, service: ServiceProfile):
        """Probabilistically inject degradation or recovery."""
        if service.state == "NORMAL":
            if random.random() < SIMULATOR.anomaly_probability:
                service.state = "DEGRADING"
                service.degradation_start = self.tick
                service.degradation_factor = 1.0
        elif service.state == "DEGRADING":
            elapsed = self.tick - service.degradation_start
            service.degradation_factor = 1.0 + (elapsed * 0.1)
            if service.degradation_factor > 4.0:
                service.state = "CRITICAL"
            if elapsed > SIMULATOR.degradation_duration_sec and random.random() < 0.1:
                service.state = "RECOVERING"
        elif service.state == "CRITICAL":
            if random.random() < 0.05:
                service.state = "RECOVERING"
        elif service.state == "RECOVERING":
            service.degradation_factor *= 0.8
            if service.degradation_factor < 1.05:
                service.state = "NORMAL"
                service.degradation_factor = 1.0

    def generate_y1564_result(self, service: ServiceProfile, stream_id: int) -> dict:
        """Generate a Y.1564 service activation test result (ITU-T Y.1564)."""
        self._maybe_inject_anomaly(service)
        noise = random.gauss(1.0, 0.05)
        factor = service.degradation_factor * noise

        latency = service.baseline_latency_us * factor
        jitter = service.baseline_jitter_us * factor * random.uniform(0.8, 1.5)
        throughput = service.baseline_throughput_kbps / factor
        loss = min(service.baseline_loss_ratio * factor * factor, 1.0)

        pass_fail = "PASS"
        if latency > service.sla_max_latency_us or loss > service.sla_max_loss_ratio:
            pass_fail = "FAIL"

        return {
            "test_id": str(uuid.uuid4()),
            "timestamp": datetime.now(timezone.utc).isoformat(),
            "service_id": service.service_id,
            "service_type": service.service_type,
            "stream_id": stream_id,
            "metrics": {
                "throughput_kbps": round(throughput, 2),
                "frame_loss_ratio": round(loss, 6),
                "latency_us": round(latency, 1),
                "jitter_us": round(jitter, 1),
                "availability_pct": round(100.0 - (loss * 100), 4),
            },
            "pass_fail": pass_fail,
            "acceptance_criteria": {
                "cir_kbps": round(service.baseline_throughput_kbps, 0),
                "max_latency_us": round(service.sla_max_latency_us, 0),
                "max_jitter_us": round(service.sla_max_jitter_us, 0),
                "max_frame_loss_ratio": service.sla_max_loss_ratio,
            },
            "test_phase": random.choice(["SERVICE_CONFIG", "SERVICE_PERFORMANCE"]),
            "service_state": service.state,
        }

    def generate_twamp_measurement(self, session_id: int) -> dict:
        """Generate a TWAMP two-way measurement (RFC 5357)."""
        base_rtt = random.uniform(400, 5000)
        asymmetry = random.uniform(0.4, 0.6)
        noise = random.gauss(1.0, 0.03)

        spike = 1.0
        if random.random() < 0.02:
            spike = random.uniform(2.0, 8.0)

        rtt = base_rtt * noise * spike
        forward_delay = rtt * asymmetry
        reverse_delay = rtt * (1 - asymmetry)
        jitter = abs(random.gauss(0, base_rtt * 0.05))
        loss = 0.0 if random.random() > 0.005 else random.uniform(0.1, 2.0)

        return {
            "session_id": f"TWAMP-{session_id:03d}",
            "timestamp": datetime.now(timezone.utc).isoformat(),
            "sender_address": f"10.{random.randint(1,254)}.{random.randint(1,254)}.{random.randint(1,254)}",
            "reflector_address": f"10.{random.randint(1,254)}.{random.randint(1,254)}.{random.randint(1,254)}",
            "round_trip_delay_us": round(rtt, 1),
            "forward_delay_us": round(forward_delay, 1),
            "reverse_delay_us": round(reverse_delay, 1),
            "jitter_us": round(jitter, 1),
            "packet_loss_pct": round(loss, 3),
            "dscp": random.choice([0, 26, 34, 46]),
            "packet_size_bytes": random.choice([64, 128, 256, 512, 1024]),
        }

    def generate_cfm_event(self, domain_id: int) -> dict:
        """Generate a CFM connectivity event (IEEE 802.1ag)."""
        event_types = [
            ("CC_RECEIVED", 0.85),
            ("CC_TIMEOUT", 0.05),
            ("RDI_RECEIVED", 0.03),
            ("PORT_STATUS_CHANGE", 0.02),
            ("INTERFACE_STATUS_CHANGE", 0.02),
            ("AIS_RECEIVED", 0.02),
            ("LCK_RECEIVED", 0.01),
        ]
        event_type = random.choices(
            [e[0] for e in event_types], weights=[e[1] for e in event_types]
        )[0]

        severity = "INFO"
        if event_type in ("CC_TIMEOUT", "RDI_RECEIVED", "AIS_RECEIVED"):
            severity = "WARNING"
        elif event_type == "LCK_RECEIVED":
            severity = "CRITICAL"

        return {
            "event_id": str(uuid.uuid4()),
            "timestamp": datetime.now(timezone.utc).isoformat(),
            "domain_name": f"CUSTOMER-{domain_id:02d}",
            "domain_level": random.randint(3, 7),
            "association_name": f"MA-{random.randint(1,20):02d}",
            "mep_id": random.randint(1, 8191),
            "remote_mep_id": random.randint(1, 8191),
            "event_type": event_type,
            "severity": severity,
            "vlan_id": random.choice([100, 200, 300, 400, 500]),
            "interface": f"eth-{random.randint(1,4)}/{random.randint(1,12)}",
        }

    def stream(self) -> Generator[tuple[str, dict], None, None]:
        """Infinite generator yielding (topic, record) tuples."""
        while True:
            self.tick += 1

            for service in self.services:
                for stream_id in range(1, SIMULATOR.streams_per_service + 1):
                    record = self.generate_y1564_result(service, stream_id)
                    yield (TOPICS.y1564_results, record)

            for session_id in range(1, SIMULATOR.twamp_sessions + 1):
                record = self.generate_twamp_measurement(session_id)
                yield (TOPICS.twamp_measurements, record)

            for domain_id in range(1, SIMULATOR.cfm_domains + 1):
                if random.random() < 0.3:
                    record = self.generate_cfm_event(domain_id)
                    yield (TOPICS.cfm_events, record)

            yield ("__TICK__", {"tick": self.tick})


def create_status_table(stats: dict, tick: int) -> Table:
    """Create a rich table showing simulator status."""
    table = Table(title=f"NetPulse AI — OAM Simulator [Tick {tick}]")
    table.add_column("Topic", style="cyan")
    table.add_column("Messages Sent", style="green", justify="right")
    table.add_column("Last Value", style="yellow")

    for topic, info in stats.items():
        table.add_row(topic, str(info["count"]), info.get("last", "—"))

    return table


@click.command()
@click.option("--cloud", is_flag=True, help="Use Confluent Cloud (reads env vars)")
@click.option("--dry-run", is_flag=True, help="Print to console, don't produce to Kafka")
@click.option("--rate", default=1.0, type=float, help="Messages per second multiplier")
def main(cloud: bool, dry_run: bool, rate: float):
    """Start the OAM data simulator."""
    console.print("[bold green]NetPulse AI — OAM Simulator Starting[/]")
    console.print(f"  Mode: {'Confluent Cloud' if cloud else 'Local Kafka'}")
    console.print(f"  Dry Run: {dry_run}")
    console.print(f"  Rate: {rate}x")
    console.print(f"  Services: {SIMULATOR.num_services}")
    console.print(f"  Streams/Service: {SIMULATOR.streams_per_service}")
    console.print(f"  TWAMP Sessions: {SIMULATOR.twamp_sessions}")
    console.print(f"  CFM Domains: {SIMULATOR.cfm_domains}")
    console.print()

    simulator = OamSimulator()
    producer = None if dry_run else OamKafkaProducer(use_cloud=cloud)

    stats = {
        TOPICS.y1564_results: {"count": 0, "last": "—"},
        TOPICS.twamp_measurements: {"count": 0, "last": "—"},
        TOPICS.cfm_events: {"count": 0, "last": "—"},
    }
    current_tick = 0

    try:
        with Live(create_status_table(stats, 0), refresh_per_second=2, console=console) as live:
            for topic, record in simulator.stream():
                if topic == "__TICK__":
                    current_tick = record["tick"]
                    live.update(create_status_table(stats, current_tick))
                    time.sleep(SIMULATOR.produce_interval_sec / rate)
                    continue

                if dry_run:
                    pass
                else:
                    producer.produce(topic, record)

                if topic in stats:
                    stats[topic]["count"] += 1
                    if topic == TOPICS.y1564_results:
                        stats[topic]["last"] = (
                            f"{record['service_id']} stream-{record['stream_id']} "
                            f"lat={record['metrics']['latency_us']}µs "
                            f"[{record['service_state']}]"
                        )
                    elif topic == TOPICS.twamp_measurements:
                        stats[topic]["last"] = (
                            f"{record['session_id']} "
                            f"rtt={record['round_trip_delay_us']}µs"
                        )
                    elif topic == TOPICS.cfm_events:
                        stats[topic]["last"] = (
                            f"{record['domain_name']} "
                            f"{record['event_type']} [{record['severity']}]"
                        )

    except KeyboardInterrupt:
        console.print("\n[yellow]Simulator stopped.[/]")
    finally:
        if producer:
            producer.flush()


if __name__ == "__main__":
    main()
