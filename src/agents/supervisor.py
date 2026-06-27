"""SupervisorAgent — orchestrates all specialized agents in parallel then serial stages."""

from __future__ import annotations

import asyncio
import time
from typing import Any

import structlog

from src.agents.base import AgentResult
from src.agents.deployment_agent import DeploymentAgent
from src.agents.kubernetes_agent import KubernetesAgent
from src.agents.logs_agent import LogsAgent
from src.agents.metrics_agent import MetricsAgent
from src.agents.rca_agent import RCAAgent
from src.agents.runbook_agent import RunbookAgent
from src.agents.trace_agent import TraceAgent
from src.models.incident import IncidentContext

logger = structlog.get_logger(__name__)


class SupervisorAgent:
    def __init__(
        self,
        metrics_agent: MetricsAgent,
        logs_agent: LogsAgent,
        trace_agent: TraceAgent,
        deployment_agent: DeploymentAgent,
        kubernetes_agent: KubernetesAgent,
        runbook_agent: RunbookAgent,
        rca_agent: RCAAgent,
    ) -> None:
        self._metrics = metrics_agent
        self._logs = logs_agent
        self._traces = trace_agent
        self._deployment = deployment_agent
        self._kubernetes = kubernetes_agent
        self._runbook = runbook_agent
        self._rca = rca_agent

    async def run(self, context: IncidentContext) -> dict[str, Any]:
        """Orchestrate the full multi-agent analysis pipeline."""
        total_start = time.monotonic()
        state: dict[str, Any] = {}

        logger.info(
            "supervisor.starting",
            service=context.service,
            severity=context.severity,
            correlation_id=context.correlation_id,
        )

        # Stage 1: Run parallel specialist agents
        stage1_results = await self._run_parallel_agents(context, state)
        state.update(stage1_results)

        # Stage 2: Runbook retrieval (uses stage 1 outputs)
        runbook_result = await self._runbook.safe_analyze(context, state)
        state["runbook_analysis"] = self._result_to_dict(runbook_result)

        # Stage 3: RCA synthesis (uses all prior outputs)
        rca_result = await self._rca.safe_analyze(context, state)
        state["rca_analysis"] = self._result_to_dict(rca_result)

        total_latency_ms = int((time.monotonic() - total_start) * 1000)
        state["total_latency_ms"] = total_latency_ms
        state["overall_confidence"] = self._compute_overall_confidence(state)

        logger.info(
            "supervisor.complete",
            service=context.service,
            latency_ms=total_latency_ms,
            confidence=state["overall_confidence"],
        )

        return state

    async def _run_parallel_agents(
        self, context: IncidentContext, state: dict[str, Any]
    ) -> dict[str, Any]:
        """Run the five specialist agents concurrently, tolerating individual failures."""
        tasks = [
            ("metrics_analysis", self._metrics.safe_analyze(context, state)),
            ("logs_analysis", self._logs.safe_analyze(context, state)),
            ("trace_analysis", self._traces.safe_analyze(context, state)),
            ("deployment_analysis", self._deployment.safe_analyze(context, state)),
            ("k8s_analysis", self._kubernetes.safe_analyze(context, state)),
        ]

        names = [t[0] for t in tasks]
        coros = [t[1] for t in tasks]

        results: list[AgentResult | BaseException] = await asyncio.gather(
            *coros, return_exceptions=True
        )

        combined: dict[str, Any] = {}
        for name, result in zip(names, results):
            if isinstance(result, BaseException):
                logger.error("supervisor.agent_exception", agent=name, error=str(result))
                combined[name] = {"error": str(result), "findings": {}, "confidence": 0.0}
            else:
                combined[name] = self._result_to_dict(result)
                if not result.succeeded:
                    logger.warning("supervisor.agent_failed", agent=name, error=result.error)

        return combined

    def _result_to_dict(self, result: AgentResult) -> dict[str, Any]:
        return {
            "agent_name": result.agent_name,
            "findings": result.findings,
            "confidence": result.confidence,
            "tokens_used": result.tokens_used,
            "latency_ms": result.latency_ms,
            "error": result.error,
        }

    def _compute_overall_confidence(self, state: dict[str, Any]) -> float:
        keys = [
            "metrics_analysis", "logs_analysis", "trace_analysis",
            "deployment_analysis", "k8s_analysis", "rca_analysis",
        ]
        scores = [
            state[k]["confidence"]
            for k in keys
            if k in state and isinstance(state[k].get("confidence"), (int, float))
        ]
        return round(sum(scores) / len(scores), 3) if scores else 0.0
