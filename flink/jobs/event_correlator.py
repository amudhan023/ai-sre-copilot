"""
Flink Event Correlator Job
--------------------------
Consumes events from all SRE signal topics, performs event-time windowing
per service, and emits enriched CorrelatedEvents to the incidents topic
when meaningful activity is detected (alert_count > 0 in a 5-minute window).

Fault tolerance: Flink checkpointing every 30 seconds (configured in
JobManager env). State backend: filesystem (see docker-compose).
"""

from __future__ import annotations

import json
import logging
import os
import uuid
from dataclasses import asdict, dataclass
from datetime import datetime, timezone
from enum import StrEnum

from pyflink.common import Duration, SimpleStringSchema, Time, WatermarkStrategy
from pyflink.common.typeinfo import Types
from pyflink.datastream import StreamExecutionEnvironment
from pyflink.datastream.connectors.kafka import (
    KafkaOffsetsInitializer,
    KafkaRecordSerializationSchema,
    KafkaSink,
    KafkaSource,
)
from pyflink.datastream.functions import (
    AggregateFunction,
    ProcessWindowFunction,
)
from pyflink.datastream.window import TumblingEventTimeWindows

logging.basicConfig(level=logging.INFO)
log = logging.getLogger(__name__)

BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:29092")
GROUP_ID = "flink-event-correlator"
INPUT_TOPICS = ["alerts", "logs", "metrics", "traces", "deployments", "kubernetes-events"]
OUTPUT_TOPIC = "incidents"


class Severity(StrEnum):
    CRITICAL = "critical"
    HIGH = "high"
    MEDIUM = "medium"
    LOW = "low"


@dataclass
class CorrelatedEvent:
    correlation_id: str
    service: str
    window_start: str
    window_end: str
    alert_count: int
    error_count: int
    metric_anomaly_count: int
    deployment_count: int
    k8s_event_count: int
    severity: str
    title: str
    detected_at: str

    @staticmethod
    def determine_severity(alert_count: int, error_count: int) -> Severity:
        if alert_count >= 5 or error_count >= 100:
            return Severity.CRITICAL
        if alert_count >= 3 or error_count >= 50:
            return Severity.HIGH
        if alert_count >= 1 or error_count >= 10:
            return Severity.MEDIUM
        return Severity.LOW

    def to_json(self) -> str:
        return json.dumps(asdict(self))


@dataclass
class WindowAccumulator:
    service: str = ""
    alert_count: int = 0
    error_count: int = 0
    metric_anomaly_count: int = 0
    deployment_count: int = 0
    k8s_event_count: int = 0


class EventAggregateFunction(AggregateFunction):
    """Accumulates event counts per service within a tumbling window."""

    def create_accumulator(self) -> WindowAccumulator:
        return WindowAccumulator()

    def add(self, value: tuple, accumulator: WindowAccumulator) -> WindowAccumulator:
        # value = (service, event_type, is_error)
        service, event_type, is_error = value
        accumulator.service = service
        if event_type == "alert":
            accumulator.alert_count += 1
        elif event_type == "log" and is_error:
            accumulator.error_count += 1
        elif event_type == "metric" and is_error:
            accumulator.metric_anomaly_count += 1
        elif event_type == "deployment":
            accumulator.deployment_count += 1
        elif event_type == "k8s_event":
            accumulator.k8s_event_count += 1
        return accumulator

    def get_result(self, accumulator: WindowAccumulator) -> WindowAccumulator:
        return accumulator

    def merge(self, a: WindowAccumulator, b: WindowAccumulator) -> WindowAccumulator:
        a.alert_count += b.alert_count
        a.error_count += b.error_count
        a.metric_anomaly_count += b.metric_anomaly_count
        a.deployment_count += b.deployment_count
        a.k8s_event_count += b.k8s_event_count
        return a


class CorrelationWindowFunction(ProcessWindowFunction):
    """Converts accumulated window state into a CorrelatedEvent."""

    def process(self, key: str, context, elements) -> list[str]:
        window = context.window()
        results = list(elements)
        if not results:
            return []

        acc: WindowAccumulator = results[0]

        # Only emit if there's something worth investigating
        if acc.alert_count == 0 and acc.error_count < 5:
            return []

        severity = CorrelatedEvent.determine_severity(acc.alert_count, acc.error_count)
        window_start = datetime.fromtimestamp(window.start / 1000, tz=timezone.utc).isoformat()
        window_end = datetime.fromtimestamp(window.end / 1000, tz=timezone.utc).isoformat()

        event = CorrelatedEvent(
            correlation_id=str(uuid.uuid4()),
            service=key,
            window_start=window_start,
            window_end=window_end,
            alert_count=acc.alert_count,
            error_count=acc.error_count,
            metric_anomaly_count=acc.metric_anomaly_count,
            deployment_count=acc.deployment_count,
            k8s_event_count=acc.k8s_event_count,
            severity=severity.value,
            title=f"{severity.value.upper()} incident detected in {key}",
            detected_at=datetime.now(tz=timezone.utc).isoformat(),
        )
        log.info("Emitting correlated event: service=%s severity=%s", key, severity)
        return [event.to_json()]


def parse_event(raw: str) -> tuple[str, str, bool] | None:
    """Parse raw JSON event into (service, event_type, is_error) tuple."""
    try:
        data = json.loads(raw)
        service = data.get("service", "unknown")
        event_type = data.get("event_type", "log")
        payload = data.get("payload", {})
        is_error = (
            payload.get("level", "").upper() in ("ERROR", "CRITICAL", "FATAL")
            or payload.get("severity", "").upper() in ("HIGH", "CRITICAL")
            or payload.get("is_anomaly", False)
        )
        return (service, event_type, is_error)
    except (json.JSONDecodeError, KeyError):
        return None


def extract_event_time(raw: str) -> int:
    """Extract event timestamp in milliseconds for watermarking."""
    try:
        data = json.loads(raw)
        ts = data.get("event_time", datetime.now(tz=timezone.utc).isoformat())
        dt = datetime.fromisoformat(ts.replace("Z", "+00:00"))
        return int(dt.timestamp() * 1000)
    except Exception:
        return int(datetime.now(tz=timezone.utc).timestamp() * 1000)


def build_kafka_source() -> KafkaSource:
    return (
        KafkaSource.builder()
        .set_bootstrap_servers(BOOTSTRAP_SERVERS)
        .set_topics(*INPUT_TOPICS)
        .set_group_id(GROUP_ID)
        .set_starting_offsets(KafkaOffsetsInitializer.earliest())
        .set_value_only_deserializer(SimpleStringSchema())
        .build()
    )


def build_kafka_sink() -> KafkaSink:
    return (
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


def main() -> None:
    env = StreamExecutionEnvironment.get_execution_environment()
    env.enable_checkpointing(30_000)  # checkpoint every 30s
    env.get_checkpoint_config().set_min_pause_between_checkpoints(10_000)
    env.set_parallelism(2)

    watermark_strategy = (
        WatermarkStrategy.for_bounded_out_of_orderness(Duration.of_seconds(5))
        .with_timestamp_assigner(
            lambda event, _: extract_event_time(event) if event else 0
        )
    )

    kafka_source = build_kafka_source()
    kafka_sink = build_kafka_sink()

    raw_stream = env.from_source(
        kafka_source,
        watermark_strategy,
        "Kafka Multi-Topic Source",
    )

    correlated = (
        raw_stream
        .filter(lambda e: e is not None and len(e) > 0)
        .map(parse_event, output_type=Types.PICKLED_BYTE_ARRAY())
        .filter(lambda e: e is not None)
        .key_by(lambda e: e[0])  # key by service
        .window(TumblingEventTimeWindows.of(Time.minutes(5)))
        .aggregate(EventAggregateFunction(), CorrelationWindowFunction())
        .filter(lambda e: e is not None and len(e) > 0)
    )

    correlated.sink_to(kafka_sink)

    log.info("Starting Flink Event Correlator job...")
    env.execute("SRE Copilot — Event Correlator")


if __name__ == "__main__":
    main()
