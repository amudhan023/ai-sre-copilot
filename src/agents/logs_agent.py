"""LogsAgent — analyzes error patterns and stack traces from log events."""

from __future__ import annotations

import json
import re
import time
from collections import Counter
from typing import Any

import structlog
from langchain_core.language_models import BaseChatModel
from langchain_core.messages import HumanMessage, SystemMessage
from pydantic import BaseModel, Field

from src.agents.base import AgentResult, BaseAgent
from src.models.incident import EventType, IncidentContext

logger = structlog.get_logger(__name__)

_SYSTEM_PROMPT = """You are a Senior SRE expert in log analysis and error pattern recognition.

Given a set of log events from an incident window, identify:
1. Recurring error patterns (group similar errors together)
2. Stack traces indicating application exceptions
3. Error frequency and rate of increase
4. Log volume anomalies (sudden spike or silence)
5. Cascading failure signatures (errors spreading across services)

Respond ONLY with JSON:
{
  "error_patterns": [{"pattern": str, "count": int, "first_seen": str, "last_seen": str}],
  "stack_traces": [{"exception_type": str, "message": str, "service": str}],
  "top_errors": [{"message": str, "count": int}],
  "log_volume_spike": bool,
  "cascade_detected": bool,
  "summary": str,
  "confidence": float
}
"""


class LogsFindings(BaseModel):
    error_patterns: list[dict[str, Any]] = Field(default_factory=list)
    stack_traces: list[dict[str, Any]] = Field(default_factory=list)
    top_errors: list[dict[str, Any]] = Field(default_factory=list)
    log_volume_spike: bool = False
    cascade_detected: bool = False
    summary: str = ""
    confidence: float = Field(default=0.0, ge=0.0, le=1.0)


class LogsAgent(BaseAgent):
    def __init__(self, llm: BaseChatModel) -> None:
        super().__init__(name="logs_agent", llm=llm)

    async def analyze(self, context: IncidentContext, state: dict[str, Any]) -> AgentResult:
        start = time.monotonic()

        log_events = [e for e in context.events if e.event_type == EventType.LOG]

        extracted_traces = self._extract_stack_traces(log_events)
        error_frequency = self._count_error_frequency(log_events)

        combined = {
            "service": context.service,
            "log_event_count": len(log_events),
            "log_samples": [e.payload for e in log_events[:30]],
            "extracted_stack_traces": extracted_traces,
            "error_frequency_top10": error_frequency.most_common(10),
            "log_volume_spike": len(log_events) > 100,
        }

        messages = [
            SystemMessage(content=_SYSTEM_PROMPT),
            HumanMessage(content=f"Analyze these logs:\n{json.dumps(combined, default=str)}"),
        ]

        response = await self._llm.ainvoke(messages)
        content = response.content
        tokens = response.usage_metadata.get("total_tokens", 0) if hasattr(response, "usage_metadata") and response.usage_metadata else 0

        try:
            raw = json.loads(content) if isinstance(content, str) else content
            findings = LogsFindings.model_validate(raw)
        except Exception:
            findings = LogsFindings(
                stack_traces=extracted_traces,
                top_errors=[{"message": k, "count": v} for k, v in error_frequency.most_common(5)],
                summary=str(content),
            )

        latency_ms = int((time.monotonic() - start) * 1000)
        logger.info("logs_agent.complete", service=context.service, log_events=len(log_events))

        return AgentResult(
            agent_name=self.name,
            findings=findings.model_dump(),
            confidence=findings.confidence,
            tokens_used=tokens,
            latency_ms=latency_ms,
        )

    def _extract_stack_traces(self, log_events: list[Any]) -> list[dict[str, Any]]:
        traces = []
        stack_pattern = re.compile(r"(Traceback|Exception|Error|at .+\(.+\))", re.IGNORECASE)
        for event in log_events:
            payload = event.payload
            message = payload.get("message", "") or payload.get("msg", "")
            if stack_pattern.search(str(message)):
                traces.append({
                    "exception_type": payload.get("exception_type", "Unknown"),
                    "message": str(message)[:500],
                    "service": event.service,
                    "timestamp": str(event.event_time),
                })
        return traces[:10]

    def _count_error_frequency(self, log_events: list[Any]) -> Counter[str]:
        counter: Counter[str] = Counter()
        for event in log_events:
            payload = event.payload
            level = str(payload.get("level", payload.get("severity", ""))).upper()
            if level in ("ERROR", "CRITICAL", "FATAL"):
                msg = str(payload.get("message", payload.get("msg", "unknown")))[:200]
                counter[msg] += 1
        return counter
