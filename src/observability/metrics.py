"""Prometheus metrics registry for the AI SRE Copilot."""

from prometheus_client import Counter, Gauge, Histogram

# ------------------------------------------------------------------
# Incident lifecycle
# ------------------------------------------------------------------

INCIDENTS_TOTAL = Counter(
    "sre_incidents_total",
    "Total number of incidents processed",
    ["severity", "service", "status"],
)

INCIDENTS_DURATION = Histogram(
    "sre_incident_duration_seconds",
    "End-to-end incident processing time in seconds",
    ["severity"],
    buckets=[1, 5, 15, 30, 60, 120, 300, 600],
)

ACTIVE_INCIDENTS = Gauge(
    "sre_active_incidents",
    "Number of incidents currently being investigated",
)

# ------------------------------------------------------------------
# Agent execution
# ------------------------------------------------------------------

AGENT_CALLS_TOTAL = Counter(
    "sre_agent_calls_total",
    "Total agent invocations",
    ["agent_name", "status"],
)

AGENT_LATENCY = Histogram(
    "sre_agent_latency_seconds",
    "Agent analysis latency in seconds",
    ["agent_name"],
    buckets=[0.1, 0.5, 1, 2, 5, 10, 30, 60],
)

# ------------------------------------------------------------------
# LLM usage
# ------------------------------------------------------------------

LLM_TOKENS_USED = Counter(
    "sre_llm_tokens_total",
    "Total LLM tokens consumed",
    ["model", "operation"],
)

LLM_LATENCY = Histogram(
    "sre_llm_latency_seconds",
    "LLM call latency in seconds",
    ["model"],
    buckets=[0.5, 1, 2, 5, 10, 30, 60],
)

# ------------------------------------------------------------------
# Streaming
# ------------------------------------------------------------------

KAFKA_MESSAGES_CONSUMED = Counter(
    "sre_kafka_messages_consumed_total",
    "Total Kafka messages consumed",
    ["topic"],
)

# ------------------------------------------------------------------
# Workflow
# ------------------------------------------------------------------

WORKFLOW_STEPS = Counter(
    "sre_workflow_steps_total",
    "Total workflow node executions",
    ["step_name", "status"],
)

# ------------------------------------------------------------------
# Helper functions
# ------------------------------------------------------------------


def record_incident_start(severity: str, service: str) -> None:
    ACTIVE_INCIDENTS.inc()
    INCIDENTS_TOTAL.labels(severity=severity, service=service, status="started").inc()


def record_incident_end(severity: str, service: str, duration: float, status: str) -> None:
    ACTIVE_INCIDENTS.dec()
    INCIDENTS_TOTAL.labels(severity=severity, service=service, status=status).inc()
    INCIDENTS_DURATION.labels(severity=severity).observe(duration)


def record_agent_call(agent_name: str, latency: float, status: str) -> None:
    AGENT_CALLS_TOTAL.labels(agent_name=agent_name, status=status).inc()
    AGENT_LATENCY.labels(agent_name=agent_name).observe(latency)


def record_llm_usage(model: str, operation: str, tokens: int, latency: float) -> None:
    LLM_TOKENS_USED.labels(model=model, operation=operation).inc(tokens)
    LLM_LATENCY.labels(model=model).observe(latency)


def record_workflow_step(step_name: str, status: str) -> None:
    WORKFLOW_STEPS.labels(step_name=step_name, status=status).inc()
