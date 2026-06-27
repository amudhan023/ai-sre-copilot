"""Base agent class with retry, circuit breaker, and observability integration."""

from __future__ import annotations

import time
from abc import ABC, abstractmethod
from dataclasses import dataclass, field
from typing import Any

import structlog
from langchain_core.language_models import BaseChatModel
from tenacity import retry, retry_if_exception_type, stop_after_attempt, wait_exponential

from src.models.incident import IncidentContext
from src.observability.metrics import record_agent_call, record_llm_usage
from src.utils.circuit_breaker import CircuitBreakerOpenError, CircuitBreakerRegistry

logger = structlog.get_logger(__name__)


@dataclass
class AgentResult:
    agent_name: str
    findings: dict[str, Any]
    confidence: float = 0.0
    tokens_used: int = 0
    latency_ms: int = 0
    error: str | None = None

    @property
    def succeeded(self) -> bool:
        return self.error is None


class BaseAgent(ABC):
    def __init__(
        self,
        name: str,
        llm: BaseChatModel,
        tools: list[Any] | None = None,
    ) -> None:
        self.name = name
        self._llm = llm
        self._tools = tools or []
        self._cb = CircuitBreakerRegistry.get_or_create(
            name=f"agent:{name}",
            failure_threshold=5,
            recovery_timeout=60,
        )

    # ------------------------------------------------------------------
    # Public interface
    # ------------------------------------------------------------------

    @abstractmethod
    async def analyze(self, context: IncidentContext, state: dict[str, Any]) -> AgentResult:
        """Run analysis on incident context and return structured findings."""

    async def safe_analyze(self, context: IncidentContext, state: dict[str, Any]) -> AgentResult:
        """Analyze with circuit breaker protection — never raises."""
        start = time.monotonic()
        try:
            result = await self._cb.async_call(self._analyze_with_retry, context, state)
            latency = int((time.monotonic() - start) * 1000)
            result.latency_ms = latency
            self._track_metrics(result)
            return result
        except CircuitBreakerOpenError as exc:
            logger.error("agent.circuit_open", agent=self.name, error=str(exc))
            return AgentResult(
                agent_name=self.name,
                findings={},
                error=f"Circuit breaker open: {exc}",
                latency_ms=int((time.monotonic() - start) * 1000),
            )
        except Exception as exc:
            logger.error("agent.failed", agent=self.name, error=str(exc))
            return AgentResult(
                agent_name=self.name,
                findings={},
                error=str(exc),
                latency_ms=int((time.monotonic() - start) * 1000),
            )

    # ------------------------------------------------------------------
    # Internals
    # ------------------------------------------------------------------

    @retry(
        stop=stop_after_attempt(3),
        wait=wait_exponential(multiplier=1, min=1, max=30),
        retry=retry_if_exception_type(Exception),
        reraise=True,
    )
    async def _analyze_with_retry(
        self, context: IncidentContext, state: dict[str, Any]
    ) -> AgentResult:
        return await self.analyze(context, state)

    def _track_metrics(self, result: AgentResult) -> None:
        status = "success" if result.succeeded else "error"
        record_agent_call(
            agent_name=self.name,
            latency=result.latency_ms / 1000,
            status=status,
        )
        if result.tokens_used:
            settings = __import__("src.config.settings", fromlist=["get_settings"]).get_settings()
            record_llm_usage(
                model=settings.openai.model,
                operation=self.name,
                tokens=result.tokens_used,
                latency=result.latency_ms / 1000,
            )

    def _log_result(self, result: AgentResult) -> None:
        log = logger.bind(agent=self.name, confidence=result.confidence, tokens=result.tokens_used)
        if result.succeeded:
            log.info("agent.analysis_complete")
        else:
            log.error("agent.analysis_failed", error=result.error)

    @property
    def llm(self) -> BaseChatModel:
        return self._llm
