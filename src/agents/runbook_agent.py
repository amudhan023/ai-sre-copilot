"""RunbookAgent — RAG-based retrieval of relevant runbooks and historical incidents."""

from __future__ import annotations

import json
import time
from typing import Any

import structlog
from langchain_core.language_models import BaseChatModel
from langchain_core.messages import HumanMessage, SystemMessage

from src.agents.base import AgentResult, BaseAgent
from src.models.incident import IncidentContext
from src.storage.vector_store import VectorStore

logger = structlog.get_logger(__name__)

_SYSTEM_PROMPT = """You are an SRE knowledge base assistant. Given the retrieved runbooks and
historical incidents, synthesize the most relevant remediation steps for the current incident.

Focus on:
1. Step-by-step remediation actions matching the incident symptoms
2. Historical incidents with similar patterns and how they were resolved
3. Known failure modes for the affected service
4. Escalation paths if standard remediation fails

Respond ONLY with JSON:
{
  "relevant_runbooks": [{"title": str, "relevance_score": float, "key_steps": [str]}],
  "recommended_steps": [str],
  "similar_incidents": [{"id": str, "title": str, "resolution": str, "similarity": float}],
  "escalation_path": str,
  "summary": str,
  "confidence": float
}
"""


class RunbookAgent(BaseAgent):
    def __init__(self, llm: BaseChatModel, vector_store: VectorStore) -> None:
        super().__init__(name="runbook_agent", llm=llm)
        self._vector_store = vector_store

    async def analyze(self, context: IncidentContext, state: dict[str, Any]) -> AgentResult:
        start = time.monotonic()

        query = self._build_search_query(context, state)

        docs_with_scores = await self._vector_store.similarity_search_with_score(
            query=query,
            k=5,
            filter={"service": context.service} if context.service else None,
        )

        retrieved = [
            {
                "content": doc.page_content[:1000],
                "metadata": doc.metadata,
                "similarity_score": float(score),
            }
            for doc, score in docs_with_scores
        ]

        combined = {
            "service": context.service,
            "severity": context.severity,
            "incident_title": context.title,
            "retrieved_documents": retrieved,
            "metrics_analysis": state.get("metrics_analysis", {}),
            "logs_analysis": state.get("logs_analysis", {}),
        }

        messages = [
            SystemMessage(content=_SYSTEM_PROMPT),
            HumanMessage(
                content=f"Retrieved context for incident:\n{json.dumps(combined, default=str)}"
            ),
        ]

        response = await self._llm.ainvoke(messages)
        content = response.content
        tokens = response.usage_metadata.get("total_tokens", 0) if hasattr(response, "usage_metadata") and response.usage_metadata else 0

        try:
            raw = json.loads(content) if isinstance(content, str) else content
            findings = raw
            confidence = float(raw.get("confidence", 0.6))
        except Exception:
            findings = {
                "relevant_runbooks": [],
                "recommended_steps": [],
                "similar_incidents": [],
                "retrieved_raw": retrieved,
                "summary": str(content),
            }
            confidence = 0.4

        latency_ms = int((time.monotonic() - start) * 1000)
        logger.info(
            "runbook_agent.complete",
            service=context.service,
            docs_retrieved=len(retrieved),
        )

        return AgentResult(
            agent_name=self.name,
            findings=findings,
            confidence=confidence,
            tokens_used=tokens,
            latency_ms=latency_ms,
        )

    def _build_search_query(self, context: IncidentContext, state: dict[str, Any]) -> str:
        parts = [
            f"Service: {context.service}",
            f"Severity: {context.severity}",
            f"Title: {context.title}",
        ]
        if metrics := state.get("metrics_analysis", {}).get("summary"):
            parts.append(f"Metrics: {metrics}")
        if logs := state.get("logs_analysis", {}).get("summary"):
            parts.append(f"Logs: {logs}")
        return "\n".join(parts)
