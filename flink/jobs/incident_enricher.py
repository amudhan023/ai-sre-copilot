"""
Flink Incident Enricher Job
----------------------------
Consumes raw correlated events from the incidents topic, enriches them with:
  - Severity classification based on alert_count and error_rate
  - Environment metadata (env, region, cluster)
  - De-duplication using Flink keyed state with 10-minute TTL

Produces enriched IncidentContext JSON back to the incidents topic.
"""

from __future__ import annotations

import json
import logging
import os
import uuid
from dataclasses import asdict, dataclass
from datetime import datetime, timezone
from typing import Any

from pyflink.common import Duration, SimpleStringSchema, WatermarkStrategy
from pyflink.common.state import ValueStateDescriptor
from pyflink.common.typeinfo import Types
from pyflink.datastream import StreamExecutionEnvironment
from pyflink.datastream.connectors.kafka import (
    KafkaOffsetsInitializer,
    KafkaRecordSerializationSchema,
    KafkaSink,
    KafkaSource,
)
from pyflink.datastream.functions import KeyedProcessFunction

logging.basicConfig(level=logging.INFO)
log = logging.getLogger(__name__)

BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:29092")
ENVIRONMENT = os.getenv("APP_ENVIRONMENT", "production")
REGION = os.getenv("REGION", "us-east-1")
CLUSTER = os.getenv("CLUSTER", "prod-cluster-01")
GROUP_ID = "flink-incident-enricher"
INPUT_TOPIC = "incidents"
OUTPUT_TOPIC = "incidents"  # enriched events back to same topic

DEDUP_TTL_MS = 10 * 60 * 1000  # 10 minutes


@dataclass
class EnrichedIncidentContext:
    correlation_id: str
    title: str
    severity: str
    service: str
    environment: str
    region: str
    cluster: str
    alert_count: int
    error_count: int
    metric_anomaly_count: int
    deployment_count: int
    k8s_event_count: int
    window_start: str
    window_end: str
    detected_at: str
    enriched: bool = True
    enriched_at: str = ""
    affected_services: list[str] = None  # type: ignore

    def __post_init__(self) -> None:
        if not self.enriched_at:
            self.enriched_at = datetime.now(tz=timezone.utc).isoformat()
        if self.affected_services is None:
            self.affected_services = [self.service]

    def to_json(self) -> str:
        return json.dumps(asdict(self))


def classify_severity(alert_count: int, error_count: int, metric_anomalies: int) -> str:
    if alert_count >= 5 or error_count >= 100 or metric_anomalies >= 10:
        return "critical"
    if alert_count >= 3 or error_count >= 50 or metric_anomalies >= 5:
        return "high"
    if alert_count >= 1 or error_count >= 10 or metric_anomalies >= 2:
        return "medium"
    return "low"


class IncidentEnricherFunction(KeyedProcessFunction):
    """
    Stateful enricher that:
    1. De-duplicates incidents by correlation_id within 10-minute TTL
    2. Adds environment metadata
    3. Reclassifies severity with full context
    """

    def open(self, runtime_context: Any) -> None:
        # Keyed state: stores last seen timestamp for dedup
        descriptor = ValueStateDescriptor("last_seen_ts", Types.LONG())
        self.last_seen_state = runtime_context.get_state(descriptor)

    def process_element(self, value: str, ctx: KeyedProcessFunction.Context) -> Any:
        try:
            data: dict[str, Any] = json.loads(value)
        except json.JSONDecodeError:
            return

        # Skip already-enriched events to prevent loops
        if data.get("enriched"):
            return

        current_ts = ctx.timestamp() or int(datetime.now(tz=timezone.utc).timestamp() * 1000)
        last_seen = self.last_seen_state.value()

        # De-duplicate: skip if we've seen this correlation_id recently
        if last_seen and (current_ts - last_seen) < DEDUP_TTL_MS:
            log.debug(
                "Deduplicating incident correlation_id=%s", data.get("correlation_id")
            )
            return

        # Update dedup state
        self.last_seen_state.update(current_ts)

        # Register cleanup timer to clear state after TTL
        ctx.timer_service().register_event_time_timer(current_ts + DEDUP_TTL_MS)

        # Classify severity with full signal context
        severity = classify_severity(
            alert_count=data.get("alert_count", 0),
            error_count=data.get("error_count", 0),
            metric_anomalies=data.get("metric_anomaly_count", 0),
        )

        enriched = EnrichedIncidentContext(
            correlation_id=data.get("correlation_id", str(uuid.uuid4())),
            title=data.get("title", f"Incident in {data.get('service', 'unknown')}"),
            severity=severity,
            service=data.get("service", "unknown"),
            environment=ENVIRONMENT,
            region=REGION,
            cluster=CLUSTER,
            alert_count=data.get("alert_count", 0),
            error_count=data.get("error_count", 0),
            metric_anomaly_count=data.get("metric_anomaly_count", 0),
            deployment_count=data.get("deployment_count", 0),
            k8s_event_count=data.get("k8s_event_count", 0),
            window_start=data.get("window_start", ""),
            window_end=data.get("window_end", ""),
            detected_at=data.get("detected_at", datetime.now(tz=timezone.utc).isoformat()),
            affected_services=data.get("affected_services", [data.get("service", "unknown")]),
        )

        log.info(
            "Enriched incident: service=%s severity=%s correlation_id=%s",
            enriched.service,
            enriched.severity,
            enriched.correlation_id,
        )
        yield enriched.to_json()

    def on_timer(self, timestamp: int, ctx: KeyedProcessFunction.OnTimerContext) -> Any:
        # Clear dedup state after TTL expires
        self.last_seen_state.clear()


def main() -> None:
    env = StreamExecutionEnvironment.get_execution_environment()
    env.enable_checkpointing(30_000)
    env.set_parallelism(2)

    watermark_strategy = WatermarkStrategy.for_bounded_out_of_orderness(
        Duration.of_seconds(5)
    )

    kafka_source = (
        KafkaSource.builder()
        .set_bootstrap_servers(BOOTSTRAP_SERVERS)
        .set_topics(INPUT_TOPIC)
        .set_group_id(GROUP_ID)
        .set_starting_offsets(KafkaOffsetsInitializer.earliest())
        .set_value_only_deserializer(SimpleStringSchema())
        .build()
    )

    kafka_sink = (
        KafkaSink.builder()
        .set_bootstrap_servers(BOOTSTRAP_SERVERS)
        .set_record_serializer(
            KafkaRecordSerializationSchema.builder()
            .set_topic(OUTPUT_TOPIC)
            .set_value_serialization_schema(SimpleStringSchema())
            .build()
        )
        .build()
    )

    raw_stream = env.from_source(kafka_source, watermark_strategy, "Incidents Kafka Source")

    enriched_stream = (
        raw_stream
        .filter(lambda e: e is not None and len(e) > 0)
        .key_by(lambda e: json.loads(e).get("service", "unknown") if e else "unknown")
        .process(IncidentEnricherFunction())
        .filter(lambda e: e is not None)
    )

    enriched_stream.sink_to(kafka_sink)

    log.info("Starting Flink Incident Enricher job...")
    env.execute("SRE Copilot — Incident Enricher")


if __name__ == "__main__":
    main()
