"""MetricsAgent — analyzes metric anomalies from Prometheus data."""

from __future__ import annotations

import json
import time
from typing import Any

import httpx
import structlog
from langchain_core.language_models import BaseChatModel
from langchain_core.messages import HumanMessage, SystemMessage
from pydantic import BaseModel, Field

from src.agents.base import AgentResult, BaseAgent
from src.models.incident import EventType, IncidentContext

logger = structlog.get_logger(__name__)

_SYSTEM_PROMPT = """You are a Senior SRE specializing in metrics analysis using the RED method
(Rate, Errors, Duration) and USE method (Utilization, Saturation, Errors).

Given a set of metric events from an incident, identify:
1. Anomalous metric values (spikes, drops, threshold breaches)
2. Error rate changes (HTTP 5xx rates, application error counts)
3. Latency degradation (p50/p95/p99 increases)
4. Resource saturation (CPU, memory, disk, network)
5. Traffic changes that may indicate load or DDoS

Respond ONLY with a JSON object matching this schema:
{
  "anomalies": [{"metric": str, "current_value": float, "baseline": float, "deviation_pct": float}],
  "error_rate": float,
  "latency_p99": float,
  "saturation": float,
  "summary": str,
  "confidence": float
}
"""


class MetricsFindings(BaseModel):
    anomalies: list[dict[str, Any]] = Field(default_factory=list)
    error_rate: float = 0.0
    latency_p99: float = 0.0
    saturation: float = 0.0
    summary: str = ""
    confidence: float = Field(default=0.0, ge=0.0, le=1.0)


class MetricsAgent(BaseAgent):
    def __init__(self, llm: BaseChatModel, prometheus_url: str = "http://localhost:9090") -> None:
        super().__init__(name="metrics_agent", llm=llm)
        self._prometheus_url = prometheus_url

    async def analyze(self, context: IncidentContext, state: dict[str, Any]) -> AgentResult:
        start = time.monotonic()

        metric_events = [
            e for e in context.events if e.event_type == EventType.METRIC
        ]
        prometheus_data = await self._query_prometheus(context.service)

        combined = {
            "service": context.service,
            "severity": context.severity,
            "event_count": len(metric_events),
            "error_rate_from_context": context.error_rate,
            "latency_p99_from_context": context.latency_p99,
            "metric_events": [e.payload for e in metric_events[:20]],
            "prometheus_data": prometheus_data,
        }

        messages = [
            SystemMessage(content=_SYSTEM_PROMPT),
            HumanMessage(content=f"Analyze these metrics:\n{json.dumps(combined, default=str)}"),
        ]

        response = await self._llm.ainvoke(messages)
        content = response.content
        tokens = response.usage_metadata.get("total_tokens", 0) if hasattr(response, "usage_metadata") and response.usage_metadata else 0

        try:
            raw = json.loads(content) if isinstance(content, str) else content
            findings = MetricsFindings.model_validate(raw)
        except Exception:
            findings = MetricsFindings(
                summary=str(content),
                error_rate=context.error_rate or 0.0,
                latency_p99=context.latency_p99 or 0.0,
            )

        latency_ms = int((time.monotonic() - start) * 1000)
        logger.info("metrics_agent.complete", service=context.service, confidence=findings.confidence)

        return AgentResult(
            agent_name=self.name,
            findings=findings.model_dump(),
            confidence=findings.confidence,
            tokens_used=tokens,
            latency_ms=latency_ms,
        )

    async def _query_prometheus(self, service: str) -> dict[str, Any]:
        """Query Prometheus for key RED metrics for the affected service."""
        try:
            async with httpx.AsyncClient(timeout=10.0) as client:
                queries = {
                    "error_rate": f'rate(http_requests_total{{service="{service}",status=~"5.."}}[5m])',
                    "request_rate": f'rate(http_requests_total{{service="{service}"}}[5m])',
                    "latency_p99": f'histogram_quantile(0.99, rate(http_request_duration_seconds_bucket{{service="{service}"}}[5m]))',
                    "cpu_usage": f'rate(container_cpu_usage_seconds_total{{container="{service}"}}[5m])',
                }
                results: dict[str, Any] = {}
                for name, query in queries.items():
                    try:
                        resp = await client.get(
                            f"{self._prometheus_url}/api/v1/query",
                            params={"query": query},
                        )
                        data = resp.json()
                        if data.get("status") == "success" and data["data"]["result"]:
                            results[name] = data["data"]["result"][0]["value"][1]
                    except Exception:
                        results[name] = None
                return results
        except Exception as exc:
            logger.warning("metrics_agent.prometheus_unavailable", error=str(exc))
            return {}

    async def _get_metric_history(self, service: str, metric: str, minutes: int = 30) -> list[Any]:
        """Fetch time-series history from Prometheus."""
        try:
            import time as _time
            end = _time.time()
            start_ts = end - minutes * 60
            async with httpx.AsyncClient(timeout=10.0) as client:
                resp = await client.get(
                    f"{self._prometheus_url}/api/v1/query_range",
                    params={
                        "query": metric,
                        "start": start_ts,
                        "end": end,
                        "step": "30s",
                    },
                )
                data = resp.json()
                if data.get("status") == "success":
                    return data["data"]["result"]
        except Exception as exc:
            logger.warning("metrics_agent.history_unavailable", error=str(exc))
        return []
