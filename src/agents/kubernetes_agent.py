"""KubernetesAgent — analyzes K8s events for pod crashes and resource issues."""

from __future__ import annotations

import json
import time
from typing import Any

import structlog
from langchain_core.language_models import BaseChatModel
from langchain_core.messages import HumanMessage, SystemMessage
from pydantic import BaseModel, Field

from src.agents.base import AgentResult, BaseAgent
from src.models.incident import EventType, IncidentContext

logger = structlog.get_logger(__name__)

_SYSTEM_PROMPT = """You are a Kubernetes expert analyzing cluster events for incident root causes.

Given Kubernetes events, identify:
1. Pod crashes (OOMKilled, CrashLoopBackOff, Error exit codes)
2. OOM kills indicating memory pressure
3. Scheduling failures (insufficient resources, taints, affinity)
4. Deployment rollout issues (image pull errors, readiness failures)
5. Resource saturation at node or namespace level
6. HPA scaling events that may indicate load issues

Respond ONLY with JSON:
{
  "pod_issues": [{"pod": str, "namespace": str, "reason": str, "message": str, "count": int}],
  "oom_kills": int,
  "crashloop_pods": [str],
  "scheduling_failures": [{"pod": str, "reason": str}],
  "resource_saturation": {"cpu_pct": float, "memory_pct": float, "nodes_affected": int},
  "hpa_events": [{"deployment": str, "from_replicas": int, "to_replicas": int}],
  "summary": str,
  "confidence": float
}
"""


class K8sFindings(BaseModel):
    pod_issues: list[dict[str, Any]] = Field(default_factory=list)
    oom_kills: int = 0
    crashloop_pods: list[str] = Field(default_factory=list)
    scheduling_failures: list[dict[str, Any]] = Field(default_factory=list)
    resource_saturation: dict[str, Any] = Field(default_factory=dict)
    hpa_events: list[dict[str, Any]] = Field(default_factory=list)
    summary: str = ""
    confidence: float = Field(default=0.0, ge=0.0, le=1.0)


class KubernetesAgent(BaseAgent):
    def __init__(self, llm: BaseChatModel) -> None:
        super().__init__(name="kubernetes_agent", llm=llm)

    async def analyze(self, context: IncidentContext, state: dict[str, Any]) -> AgentResult:
        start = time.monotonic()

        k8s_events = [e for e in context.events if e.event_type == EventType.K8S_EVENT]

        pod_events = await self._get_pod_events(context.service)
        resource_status = await self._check_resource_limits(context.service)

        combined = {
            "service": context.service,
            "k8s_event_count": len(k8s_events),
            "k8s_events_from_kafka": [e.payload for e in k8s_events[:30]],
            "pod_events": pod_events,
            "resource_status": resource_status,
        }

        messages = [
            SystemMessage(content=_SYSTEM_PROMPT),
            HumanMessage(
                content=f"Analyze these Kubernetes events:\n{json.dumps(combined, default=str)}"
            ),
        ]

        response = await self._llm.ainvoke(messages)
        content = response.content
        tokens = response.usage_metadata.get("total_tokens", 0) if hasattr(response, "usage_metadata") and response.usage_metadata else 0

        try:
            raw = json.loads(content) if isinstance(content, str) else content
            findings = K8sFindings.model_validate(raw)
        except Exception:
            findings = K8sFindings(summary=str(content))

        latency_ms = int((time.monotonic() - start) * 1000)
        logger.info(
            "k8s_agent.complete",
            service=context.service,
            oom_kills=findings.oom_kills,
            crashloop_pods=len(findings.crashloop_pods),
        )

        return AgentResult(
            agent_name=self.name,
            findings=findings.model_dump(),
            confidence=findings.confidence,
            tokens_used=tokens,
            latency_ms=latency_ms,
        )

    async def _get_pod_events(self, service: str) -> list[dict[str, Any]]:
        """Mock: retrieve recent pod events from Kubernetes API."""
        return [
            {
                "type": "Warning",
                "reason": "OOMKilled",
                "object": f"{service}-pod-abc123",
                "namespace": "production",
                "message": "Container was killed due to OOM",
                "count": 3,
                "first_time": "2025-01-01T00:00:00Z",
                "last_time": "2025-01-01T00:05:00Z",
            },
            {
                "type": "Warning",
                "reason": "BackOff",
                "object": f"{service}-pod-def456",
                "namespace": "production",
                "message": "Back-off restarting failed container",
                "count": 10,
                "first_time": "2025-01-01T00:01:00Z",
                "last_time": "2025-01-01T00:06:00Z",
            },
        ]

    async def _get_deployment_status(self, service: str) -> dict[str, Any]:
        """Mock: get Kubernetes Deployment status."""
        return {
            "name": service,
            "namespace": "production",
            "desired_replicas": 5,
            "ready_replicas": 2,
            "unavailable_replicas": 3,
            "conditions": [
                {"type": "Available", "status": "False", "reason": "MinimumReplicasUnavailable"}
            ],
        }

    async def _check_resource_limits(self, service: str) -> dict[str, Any]:
        """Mock: check resource utilization at namespace/node level."""
        return {
            "namespace": "production",
            "cpu_request_pct": 85.0,
            "memory_request_pct": 92.0,
            "nodes_under_pressure": 2,
            "total_nodes": 10,
        }
