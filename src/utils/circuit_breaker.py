"""Circuit breaker implementation for fault isolation."""

from __future__ import annotations

import asyncio
import time
from enum import StrEnum
from typing import Any, Callable

import structlog

logger = structlog.get_logger(__name__)


class CircuitState(StrEnum):
    CLOSED = "closed"
    OPEN = "open"
    HALF_OPEN = "half_open"


class CircuitBreakerOpenError(Exception):
    def __init__(self, name: str) -> None:
        super().__init__(f"Circuit breaker '{name}' is OPEN — calls are blocked")
        self.circuit_name = name


class CircuitBreaker:
    def __init__(
        self,
        name: str,
        failure_threshold: int = 5,
        recovery_timeout: int = 60,
        expected_exception: type[Exception] = Exception,
    ) -> None:
        self.name = name
        self._failure_threshold = failure_threshold
        self._recovery_timeout = recovery_timeout
        self._expected_exception = expected_exception
        self._state = CircuitState.CLOSED
        self._failure_count = 0
        self._last_failure_time: float | None = None

    # ------------------------------------------------------------------
    # Properties
    # ------------------------------------------------------------------

    @property
    def state(self) -> CircuitState:
        if self._state == CircuitState.OPEN:
            if (
                self._last_failure_time is not None
                and time.monotonic() - self._last_failure_time >= self._recovery_timeout
            ):
                self._state = CircuitState.HALF_OPEN
                logger.info("circuit_breaker.half_open", name=self.name)
        return self._state

    @property
    def failure_count(self) -> int:
        return self._failure_count

    @property
    def last_failure_time(self) -> float | None:
        return self._last_failure_time

    # ------------------------------------------------------------------
    # Internal state transitions
    # ------------------------------------------------------------------

    def _on_success(self) -> None:
        self._failure_count = 0
        self._state = CircuitState.CLOSED
        logger.debug("circuit_breaker.success", name=self.name)

    def _on_failure(self, exc: Exception) -> None:
        self._failure_count += 1
        self._last_failure_time = time.monotonic()
        logger.warning(
            "circuit_breaker.failure",
            name=self.name,
            failure_count=self._failure_count,
            threshold=self._failure_threshold,
            error=str(exc),
        )
        if self._failure_count >= self._failure_threshold:
            self._state = CircuitState.OPEN
            logger.error("circuit_breaker.opened", name=self.name)

    # ------------------------------------------------------------------
    # Call methods
    # ------------------------------------------------------------------

    def call(self, func: Callable[..., Any], *args: Any, **kwargs: Any) -> Any:
        if self.state == CircuitState.OPEN:
            raise CircuitBreakerOpenError(self.name)
        try:
            result = func(*args, **kwargs)
            self._on_success()
            return result
        except self._expected_exception as exc:
            self._on_failure(exc)
            raise

    async def async_call(self, func: Callable[..., Any], *args: Any, **kwargs: Any) -> Any:
        if self.state == CircuitState.OPEN:
            raise CircuitBreakerOpenError(self.name)
        try:
            result = await func(*args, **kwargs)
            self._on_success()
            return result
        except self._expected_exception as exc:
            self._on_failure(exc)
            raise


class CircuitBreakerRegistry:
    _registry: dict[str, CircuitBreaker] = {}

    @classmethod
    def get_or_create(
        cls,
        name: str,
        failure_threshold: int = 5,
        recovery_timeout: int = 60,
        expected_exception: type[Exception] = Exception,
    ) -> CircuitBreaker:
        if name not in cls._registry:
            cls._registry[name] = CircuitBreaker(
                name=name,
                failure_threshold=failure_threshold,
                recovery_timeout=recovery_timeout,
                expected_exception=expected_exception,
            )
        return cls._registry[name]

    @classmethod
    def get_all(cls) -> dict[str, CircuitBreaker]:
        return dict(cls._registry)

    @classmethod
    def reset(cls, name: str) -> None:
        if name in cls._registry:
            del cls._registry[name]
