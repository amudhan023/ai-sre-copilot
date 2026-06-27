"""
simulate_incident.py
--------------------
Publishes a realistic synthetic incident to Kafka, simulating:
  "payment-service v2.3.1 deployment caused database connection pool exhaustion
   leading to high latency and cascading failures."

Usage:
    python scripts/simulate_incident.py
    python scripts/simulate_incident.py --bootstrap-servers localhost:9092
"""

from __future__ import annotations

import argparse
import json
import time
import uuid
from datetime import datetime, timedelta, timezone

from kafka import KafkaProducer
from kafka.errors import KafkaError


def make_producer(bootstrap_servers: str) -> KafkaProducer:
    return KafkaProducer(
        bootstrap_servers=bootstrap_servers,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        key_serializer=lambda k: k.encode("utf-8") if k else None,
        acks="all",
        retries=3,
    )


def now_minus(seconds: int) -> str:
    return (datetime.now(tz=timezone.utc) - timedelta(seconds=seconds)).isoformat()


def publish(producer: KafkaProducer, topic: str, event: dict, key: str | None = None) -> None:
    future = producer.send(topic, value=event, key=key)
    future.get(timeout=10)
    print(f"  [→ {topic}] {event.get('event_type', '?')} | {event.get('service')} | {event.get('payload', {}).get('summary', event.get('payload', {}).get('message', ''))[:60]}")


def simulate(bootstrap_servers: str) -> None:
    print(f"\n{'='*70}")
    print("  AI SRE Copilot — Incident Simulator")
    print(f"  Bootstrap: {bootstrap_servers}")
    print(f"{'='*70}\n")

    producer = make_producer(bootstrap_servers)
    service = "payment-service"
    deploy_id = f"deploy-{uuid.uuid4().hex[:8]}"

    # -----------------------------------------------------------------------
    # 1. Deployment event
    # -----------------------------------------------------------------------
    print("[1/5] Publishing deployment event...")
    publish(producer, "deployments", {
        "id": str(uuid.uuid4()),
        "event_type": "deployment",
        "source": "github-actions",
        "service": service,
        "environment": "production",
        "payload": {
            "deployment_id": deploy_id,
            "version": "v2.3.1",
            "previous_version": "v2.3.0",
            "deployer": "ci-bot",
            "summary": f"Deployed payment-service v2.3.1 to production",
            "changelog": "feat: optimise DB query batch size — increased from 100 to 10000",
            "status": "succeeded",
        },
        "event_time": now_minus(300),
    }, key=service)
    time.sleep(0.2)

    # -----------------------------------------------------------------------
    # 2. Metric events — latency spiking
    # -----------------------------------------------------------------------
    print("[2/5] Publishing metric events (latency spike)...")
    latency_values = [150.0, 850.0, 2457.3]
    for i, latency in enumerate(latency_values):
        publish(producer, "metrics", {
            "id": str(uuid.uuid4()),
            "event_type": "metric",
            "source": "prometheus",
            "service": service,
            "environment": "production",
            "payload": {
                "metric_name": "http_request_duration_p99",
                "value": latency,
                "unit": "ms",
                "threshold": 500.0,
                "is_anomaly": latency > 500,
                "labels": {"service": service, "endpoint": "/api/payment"},
                "summary": f"p99 latency = {latency}ms",
            },
            "event_time": now_minus(240 - i * 30),
        }, key=service)
        time.sleep(0.1)

    # -----------------------------------------------------------------------
    # 3. Alert events — HIGH severity
    # -----------------------------------------------------------------------
    print("[3/5] Publishing alert events...")
    alert_names = [
        "HighLatency",
        "HighLatency",
        "HighErrorRate",
        "DatabaseConnectionPoolExhausted",
        "SLOBreach",
    ]
    for i, alert_name in enumerate(alert_names):
        publish(producer, "alerts", {
            "id": str(uuid.uuid4()),
            "event_type": "alert",
            "source": "alertmanager",
            "service": service,
            "environment": "production",
            "payload": {
                "alert_name": alert_name,
                "severity": "high",
                "firing": True,
                "summary": f"{alert_name} firing for {service}",
                "description": f"Alert {alert_name} exceeded threshold. Immediate attention required.",
                "labels": {"service": service, "severity": "high"},
                "annotations": {"runbook": f"https://runbooks.internal/{alert_name.lower()}"},
            },
            "event_time": now_minus(180 - i * 20),
        }, key=service)
        time.sleep(0.1)

    # -----------------------------------------------------------------------
    # 4. Log events — ERROR level
    # -----------------------------------------------------------------------
    print("[4/5] Publishing error log events...")
    error_messages = [
        "Timeout waiting for database connection after 30000ms",
        "ConnectionPoolTimeoutError: pool size=10, checked out=10, overflow=0",
        "Failed to acquire DB connection for transaction TXN-98234",
        "Retry attempt 1/3 for payment processing job",
        "Retry attempt 2/3 for payment processing job",
        "Retry attempt 3/3 for payment processing job — GIVING UP",
        "Payment processing failed: customer_id=cust_8829",
        "Payment processing failed: customer_id=cust_9913",
        "Circuit breaker OPENED for downstream database-service",
        "Returning 503 to client: service temporarily unavailable",
    ]
    for i, message in enumerate(error_messages):
        publish(producer, "logs", {
            "id": str(uuid.uuid4()),
            "event_type": "log",
            "source": "fluentd",
            "service": service,
            "environment": "production",
            "payload": {
                "level": "ERROR",
                "message": message,
                "logger": "payment.db.pool",
                "thread": f"worker-{i % 4}",
                "trace_id": f"trace-{uuid.uuid4().hex[:16]}",
                "deploy_id": deploy_id,
            },
            "event_time": now_minus(150 - i * 10),
        }, key=service)
        time.sleep(0.05)

    # -----------------------------------------------------------------------
    # 5. Trace events — slow spans
    # -----------------------------------------------------------------------
    print("[5/5] Publishing trace events (slow spans)...")
    trace_id = uuid.uuid4().hex
    for i in range(2):
        publish(producer, "traces", {
            "id": str(uuid.uuid4()),
            "event_type": "trace",
            "source": "jaeger",
            "service": service,
            "environment": "production",
            "payload": {
                "trace_id": trace_id,
                "span_id": uuid.uuid4().hex[:16],
                "operation": "/api/payment" if i == 0 else "database.query.insert",
                "duration_ms": 2457.3 if i == 0 else 2201.8,
                "status": "error",
                "error": "deadline exceeded",
                "tags": {
                    "http.status_code": 503 if i == 0 else None,
                    "db.statement": "INSERT INTO transactions ..." if i == 1 else None,
                },
            },
            "event_time": now_minus(100 - i * 20),
        }, key=service)
        time.sleep(0.1)

    producer.flush()
    producer.close()

    print(f"\n{'='*70}")
    print(f"  Incident simulation complete!")
    print(f"  Service  : {service}")
    print(f"  Deploy ID: {deploy_id}")
    print(f"  Events   : 1 deployment + 3 metrics + 5 alerts + 10 logs + 2 traces")
    print(f"\n  The SRE Copilot will now:")
    print(f"    1. Flink correlates events in 5-minute window")
    print(f"    2. Pattern detector fires 'rapid_failure' + 'deployment_regression'")
    print(f"    3. LangGraph workflow starts investigation")
    print(f"    4. Agents analyze metrics, logs, traces, deployment, k8s")
    print(f"    5. RCA generated — root cause: DB connection pool exhausted by v2.3.1 batch change")
    print(f"    6. Slack notification + Jira ticket created")
    print(f"{'='*70}\n")


def main() -> None:
    parser = argparse.ArgumentParser(description="Simulate a production incident in AI SRE Copilot")
    parser.add_argument(
        "--bootstrap-servers",
        default="localhost:9092",
        help="Kafka bootstrap servers (default: localhost:9092)",
    )
    args = parser.parse_args()

    try:
        simulate(args.bootstrap_servers)
    except KafkaError as e:
        print(f"\nERROR: Kafka not reachable at {args.bootstrap_servers}")
        print(f"  {e}")
        print("  Run 'make dev' to start infrastructure first.")
        raise SystemExit(1)


if __name__ == "__main__":
    main()
