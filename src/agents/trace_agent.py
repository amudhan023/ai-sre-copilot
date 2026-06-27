"""TraceAgent — analyzes distributed traces for bottlenecks and errors."""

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

_SYSTEM_PROMPT = """You are a distributed systems expert specializing in trace analysis.

Given distributed trace data from an incident, identify:
1. The bottleneck service causing latency inflation
2. Slow spans (spans taking significantly longer than baseline)
3. Error spans (spans with error status or exception events)
4. Service dependency chain failures
5. Retry storms or amplification patterns

Respond ONLY with JSON:
{
  "bottleneck_service": str,
  "slow_spans": [{"service": str, "operation": str, "duration_ms": float, "baseline_ms": float}],
  "error_spans": [{"service": str, "operation": str, "error": str, "trace_id": str}],
  "p99_latency_ms": float,
  "retry_storm_detected": bool,
  "dependency_chain": [str],
  "summary": str,
  "confidence": float
}
"""


class TraceFindings(BaseModel):
    bottleneck_service: str = ""
    slow_spans: list[dict[str, Any]] = Field(default_factory=list)
    error_spans: list[dict[str, Any]] = Field(default_factory=list)
    p99_latency_ms: float = 0.0
    retry_storm_detected: bool = False
    dependency_chain: list[str] = Field(default_factory=list)
    summary: str = ""
    confidence: float = Field(default=0.0, ge=0.0, le=1.0)


class TraceAgent(BaseAgent):
    def __init__(self, llm: BaseChatModel) -> None:
        super().__init__(name="trace_agent", llm=llm)

    async def analyze(self, context: IncidentContext, state: dict[str, Any]) -> AgentResult:
        start = time.monotonic()

        trace_events = [e for e in context.events if e.event_type == EventType.TRACE]

        slow_spans = self._find_slow_spans(trace_events)
        error_spans = self._detect_error_spans(trace_events)

        combined = {
            "service": context.service,
            "affected_services": context.affected_services,
            "trace_event_count": len(trace_events),
            "trace_samples": [e.payload for e in trace_events[:20]],
            "pre_extracted_slow_spans": slow_spans,
            "pre_extracted_error_spans": error_spans,
            "latency_p99_from_context": context.latency_p99,
        }

        messages = [
            SystemMessage(content=_SYSTEM_PROMPT),
            HumanMessage(content=f"Analyze these traces:\n{json.dumps(combined, default=str)}"),
        ]

        response = await self._llm.ainvoke(messages)
        content = response.content
        tokens = response.usage_metadata.get("total_tokens", 0) if hasattr(response, "usage_metadata") and response.usage_metadata else 0

        try:
            raw = json.loads(content) if isinstance(content, str) else content
            findings = TraceFindings.model_validate(raw)
        except Exception:
            findings = TraceFindings(
                slow_spans=slow_spans,
                error_spans=error_spans,
                p99_latency_ms=context.latency_p99 or 0.0,
                summary=str(content),
            )

        latency_ms = int((time.monotonic() - start) * 1000)
        logger.info("trace_agent.complete", service=context.service, traces=len(trace_events))

        return AgentResult(
            agent_name=self.name,
            findings=findings.model_dump(),
            confidence=findings.confidence,
            tokens_used=tokens,
            latency_ms=latency_ms,
        )

    def _find_slow_spans(self, trace_events: list[Any]) -> list[dict[str, Any]]:
        slow = []
        for event in trace_events:
            p = event.payload
            duration = p.get("duration_ms", p.get("duration", 0))
            if float(duration or 0) > 1000:
                slow.append({
                    "service": event.service,
                    "operation": p.get("operation_name", p.get("name", "unknown")),
                    "duration_ms": float(duration),
                    "trace_id": p.get("trace_id", ""),
                    "span_id": p.get("span_id", ""),
                })
        return slow[:10]

    def _detect_error_spans(self, trace_events: list[Any]) -> list[dict[str, Any]]:
        errors = []
        for event in trace_events:
            p = event.payload
            status = p.get("status", p.get("status_code", ""))
            has_error = (
                str(status).upper() in ("ERROR", "2")
                or p.get("error", False)
                or p.get("otel.status_code") == "ERROR"
            )
            if has_error:
                errors.append({
                    "service": event.service,
                    "operation": p.get("operation_name", p.get("name", "unknown")),
                    "error": p.get("error_message", p.get("exception.message", "unknown error")),
                    "trace_id": p.get("trace_id", ""),
                })
        return errors[:10]
