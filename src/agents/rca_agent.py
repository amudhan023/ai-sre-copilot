"""RCAAgent — synthesizes all agent findings into a root cause analysis report."""

from __future__ import annotations

import json
import time
from datetime import datetime
from typing import Any

import structlog
from langchain_core.language_models import BaseChatModel
from langchain_core.messages import HumanMessage, SystemMessage

from src.agents.base import AgentResult, BaseAgent
from src.models.incident import IncidentContext

logger = structlog.get_logger(__name__)

_SYSTEM_PROMPT = """You are a Principal SRE responsible for writing post-incident Root Cause
Analysis (RCA) reports. You have been given structured findings from specialist agents.

Your job is to synthesize these findings into a clear, actionable RCA following the 5-whys
methodology. Be precise, avoid speculation, and cite specific evidence.

Respond ONLY with JSON:
{
  "root_cause": str,
  "contributing_factors": [str],
  "timeline": [{"timestamp": str, "event": str, "significance": str}],
  "impact": str,
  "detection_gap": str,
  "blast_radius": str,
  "confidence": float,
  "rca_markdown": str
}

The rca_markdown field should be a complete, formatted markdown RCA document.
"""


class RCAAgent(BaseAgent):
    def __init__(self, llm: BaseChatModel) -> None:
        super().__init__(name="rca_agent", llm=llm)

    async def analyze(self, context: IncidentContext, state: dict[str, Any]) -> AgentResult:
        start = time.monotonic()

        all_findings = {
            "incident": {
                "title": context.title,
                "service": context.service,
                "severity": context.severity,
                "detected_at": str(context.detected_at),
                "affected_services": context.affected_services,
            },
            "metrics_analysis": state.get("metrics_analysis", {}),
            "logs_analysis": state.get("logs_analysis", {}),
            "trace_analysis": state.get("trace_analysis", {}),
            "deployment_analysis": state.get("deployment_analysis", {}),
            "k8s_analysis": state.get("k8s_analysis", {}),
            "runbook_analysis": state.get("runbook_analysis", {}),
            "hypotheses": state.get("validated_hypotheses", []),
        }

        messages = [
            SystemMessage(content=_SYSTEM_PROMPT),
            HumanMessage(
                content=f"Generate RCA from these findings:\n{json.dumps(all_findings, default=str)}"
            ),
        ]

        response = await self._llm.ainvoke(messages)
        content = response.content
        tokens = response.usage_metadata.get("total_tokens", 0) if hasattr(response, "usage_metadata") and response.usage_metadata else 0

        try:
            raw = json.loads(content) if isinstance(content, str) else content
            findings = raw
            confidence = float(raw.get("confidence", 0.7))
        except Exception:
            findings = {
                "root_cause": "Unable to determine root cause automatically — manual investigation required.",
                "contributing_factors": [],
                "timeline": [],
                "impact": f"Service {context.service} impacted at severity {context.severity}",
                "rca_markdown": self._fallback_rca(context),
                "confidence": 0.3,
            }
            confidence = 0.3

        latency_ms = int((time.monotonic() - start) * 1000)
        logger.info("rca_agent.complete", service=context.service, confidence=confidence)

        return AgentResult(
            agent_name=self.name,
            findings=findings,
            confidence=confidence,
            tokens_used=tokens,
            latency_ms=latency_ms,
        )

    def _fallback_rca(self, context: IncidentContext) -> str:
        now = datetime.utcnow().strftime("%Y-%m-%d %H:%M UTC")
        return f"""# Root Cause Analysis

## Incident Summary
- **Service**: {context.service}
- **Severity**: {context.severity}
- **Detected**: {context.detected_at}
- **Generated**: {now}

## Status
Automated analysis was unable to produce a high-confidence RCA.
Manual investigation is required.

## Affected Services
{chr(10).join(f"- {s}" for s in context.affected_services)}

## Next Steps
1. Review metrics dashboards for {context.service}
2. Check recent deployments
3. Examine application logs for error patterns
4. Engage the on-call engineer for manual RCA
"""
