"""
Flink CEP Pattern Detector Job
-------------------------------
Uses Complex Event Processing to detect high-level failure patterns across
the event stream. Patterns detected:
  1. rapid_failure       — 3+ alerts from same service within 2 minutes
  2. deployment_regression — deployment followed by error spike within 10 min
  3. cascading_failure   — errors spreading to 3+ distinct services within 5 min

Each matched pattern emits an IncidentPattern to the incidents topic.
"""

from __future__ import annotations

import json
import logging
import os
import uuid
from dataclasses import asdict, dataclass
from datetime import datetime, timezone
from typing import Any

from pyflink.cep import CEP, Pattern
from pyflink.cep.pattern_select_function import PatternSelectFunction
from pyflink.common import Duration, SimpleStringSchema, WatermarkStrategy
from pyflink.datastream import StreamExecutionEnvironment
from pyflink.datastream.connectors.kafka import (
    KafkaOffsetsInitializer,
    KafkaRecordSerializationSchema,
    KafkaSink,
    KafkaSource,
)

logging.basicConfig(level=logging.INFO)
log = logging.getLogger(__name__)

BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:29092")
GROUP_ID = "flink-pattern-detector"
INPUT_TOPICS = ["alerts", "logs", "deployments"]
OUTPUT_TOPIC = "incidents"


@dataclass
class IncidentPattern:
    pattern_name: str
    affected_services: list[str]
    confidence: float
    detected_at: str
    event_count: int
    description: str
    correlation_id: str = ""

    def __post_init__(self) -> None:
        if not self.correlation_id:
            self.correlation_id = str(uuid.uuid4())

    def to_json(self) -> str:
        return json.dumps(asdict(self))


def parse_event(raw: str) -> dict[str, Any] | None:
    try:
        data = json.loads(raw)
        return data
    except json.JSONDecodeError:
        return None


def is_alert(event: dict) -> bool:
    return event.get("event_type") == "alert"


def is_error_log(event: dict) -> bool:
    payload = event.get("payload", {})
    return event.get("event_type") == "log" and payload.get("level", "").upper() in (
        "ERROR",
        "CRITICAL",
    )


def is_deployment(event: dict) -> bool:
    return event.get("event_type") == "deployment"


def extract_timestamp_ms(event: dict) -> int:
    try:
        ts = event.get("event_time", "")
        dt = datetime.fromisoformat(ts.replace("Z", "+00:00"))
        return int(dt.timestamp() * 1000)
    except Exception:
        return int(datetime.now(tz=timezone.utc).timestamp() * 1000)


# ---------------------------------------------------------------------------
# Pattern 1: Rapid Failure — 3+ alerts from same service within 2 minutes
# ---------------------------------------------------------------------------
class RapidFailureSelectFunction(PatternSelectFunction):
    def select(self, pattern: dict[str, list[dict]]) -> str | None:
        alerts = pattern.get("alert", [])
        if len(alerts) < 3:
            return None

        services = list({a.get("service", "unknown") for a in alerts})
        ip = IncidentPattern(
            pattern_name="rapid_failure",
            affected_services=services,
            confidence=0.90,
            detected_at=datetime.now(tz=timezone.utc).isoformat(),
            event_count=len(alerts),
            description=f"Rapid alert storm: {len(alerts)} alerts in 2 minutes for {services[0]}",
        )
        log.info("Pattern matched: rapid_failure services=%s", services)
        return ip.to_json()


# ---------------------------------------------------------------------------
# Pattern 2: Deployment Regression — deployment then error spike within 10 min
# ---------------------------------------------------------------------------
class DeploymentRegressionSelectFunction(PatternSelectFunction):
    def select(self, pattern: dict[str, list[dict]]) -> str | None:
        deployments = pattern.get("deployment", [])
        errors = pattern.get("error", [])
        if not deployments or not errors:
            return None

        deploy_services = {d.get("service", "unknown") for d in deployments}
        error_services = {e.get("service", "unknown") for e in errors}
        # Only fire when the erroring service matches the deployed service
        affected = list(deploy_services & error_services)
        if not affected:
            return None

        ip = IncidentPattern(
            pattern_name="deployment_regression",
            affected_services=affected,
            confidence=0.85,
            detected_at=datetime.now(tz=timezone.utc).isoformat(),
            event_count=len(deployments) + len(errors),
            description=f"Deployment regression detected: errors spiked after deploy on {affected}",
        )
        log.info("Pattern matched: deployment_regression services=%s", affected)
        return ip.to_json()


# ---------------------------------------------------------------------------
# Pattern 3: Cascading Failure — errors across 3+ services within 5 min
# ---------------------------------------------------------------------------
class CascadingFailureSelectFunction(PatternSelectFunction):
    def select(self, pattern: dict[str, list[dict]]) -> str | None:
        errors = pattern.get("error", [])
        services = list({e.get("service", "unknown") for e in errors})
        if len(services) < 3:
            return None

        ip = IncidentPattern(
            pattern_name="cascading_failure",
            affected_services=services,
            confidence=0.95,
            detected_at=datetime.now(tz=timezone.utc).isoformat(),
            event_count=len(errors),
            description=f"Cascading failure: errors detected across {len(services)} services",
        )
        log.info("Pattern matched: cascading_failure services=%s", services)
        return ip.to_json()


def main() -> None:
    env = StreamExecutionEnvironment.get_execution_environment()
    env.enable_checkpointing(30_000)
    env.set_parallelism(2)

    watermark_strategy = WatermarkStrategy.for_bounded_out_of_orderness(
        Duration.of_seconds(5)
    ).with_timestamp_assigner(
        lambda event, _: extract_timestamp_ms(event) if event else 0
    )

    kafka_source = (
        KafkaSource.builder()
        .set_bootstrap_servers(BOOTSTRAP_SERVERS)
        .set_topics(*INPUT_TOPICS)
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

    raw_stream = env.from_source(kafka_source, watermark_strategy, "Kafka CEP Source")
    parsed_stream = raw_stream.map(parse_event).filter(lambda e: e is not None)
    keyed_stream = parsed_stream.key_by(lambda e: e.get("service", "unknown"))

    # --- Pattern 1: Rapid Failure ---
    rapid_pattern = (
        Pattern.begin("alert")
        .where(is_alert)
        .times_or_more(3)
        .within(Duration.of_minutes(2))
    )
    rapid_matches = CEP.pattern(keyed_stream, rapid_pattern).select(
        RapidFailureSelectFunction()
    )

    # --- Pattern 2: Deployment Regression ---
    regression_pattern = (
        Pattern.begin("deployment")
        .where(is_deployment)
        .followed_by("error")
        .where(is_error_log)
        .times_or_more(5)
        .within(Duration.of_minutes(10))
    )
    regression_matches = CEP.pattern(keyed_stream, regression_pattern).select(
        DeploymentRegressionSelectFunction()
    )

    # --- Pattern 3: Cascading Failure (on global stream, not keyed) ---
    cascading_pattern = (
        Pattern.begin("error")
        .where(is_error_log)
        .times_or_more(3)
        .within(Duration.of_minutes(5))
    )
    global_keyed = parsed_stream.key_by(lambda _: "global")
    cascading_matches = CEP.pattern(global_keyed, cascading_pattern).select(
        CascadingFailureSelectFunction()
    )

    from pyflink.datastream import DataStream

    all_patterns: DataStream = rapid_matches.union(regression_matches, cascading_matches)
    all_patterns.filter(lambda e: e is not None).sink_to(kafka_sink)

    log.info("Starting Flink Pattern Detector job...")
    env.execute("SRE Copilot — Pattern Detector")


if __name__ == "__main__":
    main()
