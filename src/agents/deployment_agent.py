"""DeploymentAgent — correlates incidents with recent deployments."""

from __future__ import annotations

import json
import time
from datetime import datetime, timedelta
from typing import Any

import structlog
from langchain_core.language_models import BaseChatModel
from langchain_core.messages import HumanMessage, SystemMessage
from pydantic import BaseModel, Field

from src.agents.base import AgentResult, BaseAgent
from src.models.incident import EventType, IncidentContext

logger = structlog.get_logger(__name__)

_SYSTEM_PROMPT = """You are a Release Engineering expert analyzing deployment impact on incidents.

Given recent deployment events and an incident, determine:
1. Whether a recent deployment is correlated with the incident (timing, affected service)
2. Which specific deployment is the likely suspect
3. What changes were introduced (config, code, dependencies)
4. Whether a rollback should be recommended
5. Services that were co-deployed and may be affected

Respond ONLY with JSON:
{
  "suspect_deployment": {"id": str, "service": str, "timestamp": str, "commit": str} | null,
  "deployment_timing_correlation": bool,
  "correlation_window_minutes": int,
  "services_deployed": [str],
  "changelog_summary": str,
  "rollback_recommended": bool,
  "confidence": float,
  "summary": str
}
"""


class DeploymentFindings(BaseModel):
    suspect_deployment: dict[str, Any] | None = None
    deployment_timing_correlation: bool = False
    correlation_window_minutes: int = 0
    services_deployed: list[str] = Field(default_factory=list)
    changelog_summary: str = ""
    rollback_recommended: bool = False
    confidence: float = Field(default=0.0, ge=0.0, le=1.0)
    summary: str = ""


class DeploymentAgent(BaseAgent):
    def __init__(self, llm: BaseChatModel) -> None:
        super().__init__(name="deployment_agent", llm=llm)

    async def analyze(self, context: IncidentContext, state: dict[str, Any]) -> AgentResult:
        start = time.monotonic()

        deployment_events = [e for e in context.events if e.event_type == EventType.DEPLOYMENT]
        recent_deployments = await self._get_recent_deployments(
            context.service, context.detected_at
        )

        combined = {
            "service": context.service,
            "incident_detected_at": str(context.detected_at),
            "deployment_events_from_kafka": [e.payload for e in deployment_events],
            "recent_deployments": recent_deployments,
            "correlation_window_minutes": 30,
            "deployment_id_from_context": context.deployment_id,
        }

        messages = [
            SystemMessage(content=_SYSTEM_PROMPT),
            HumanMessage(
                content=f"Analyze deployment correlation:\n{json.dumps(combined, default=str)}"
            ),
        ]

        response = await self._llm.ainvoke(messages)
        content = response.content
        tokens = response.usage_metadata.get("total_tokens", 0) if hasattr(response, "usage_metadata") and response.usage_metadata else 0

        try:
            raw = json.loads(content) if isinstance(content, str) else content
            findings = DeploymentFindings.model_validate(raw)
        except Exception:
            findings = DeploymentFindings(summary=str(content))

        latency_ms = int((time.monotonic() - start) * 1000)
        logger.info(
            "deployment_agent.complete",
            service=context.service,
            suspect=findings.suspect_deployment is not None,
        )

        return AgentResult(
            agent_name=self.name,
            findings=findings.model_dump(),
            confidence=findings.confidence,
            tokens_used=tokens,
            latency_ms=latency_ms,
        )

    async def _get_recent_deployments(
        self, service: str, incident_time: datetime, window_minutes: int = 60
    ) -> list[dict[str, Any]]:
        """Mock deployment registry query — replace with real CD system integration."""
        cutoff = incident_time - timedelta(minutes=window_minutes)
        return [
            {
                "id": "deploy-abc123",
                "service": service,
                "version": "v2.3.1",
                "commit": "a1b2c3d",
                "deployed_at": (incident_time - timedelta(minutes=15)).isoformat(),
                "deployed_by": "ci-bot",
                "environment": "production",
                "changelog": "Updated database connection pool size; upgraded ORM version",
            }
        ]

    async def _get_deployment_diff(self, deployment_id: str) -> str:
        """Mock: fetch diff/changelog for a deployment."""
        return f"Mock diff for deployment {deployment_id}: connection pool size increased from 10 to 50"

    async def _check_deployment_timing(
        self, deployment: dict[str, Any], incident_time: datetime
    ) -> int:
        """Return minutes between deployment and incident detection."""
        dep_time = datetime.fromisoformat(deployment["deployed_at"])
        delta = incident_time - dep_time
        return int(delta.total_seconds() / 60)
