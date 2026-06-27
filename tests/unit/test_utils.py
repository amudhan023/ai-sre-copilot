"""Unit tests for retry and circuit breaker utilities."""

from __future__ import annotations

import asyncio
import time
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from src.utils.circuit_breaker import (
    CircuitBreaker,
    CircuitBreakerOpenError,
    CircuitBreakerRegistry,
    CircuitState,
)
from src.utils.retry import async_retry_with_exponential_backoff, retry_with_exponential_backoff


# =============================================================================
# Retry tests
# =============================================================================


class TestRetryWithExponentialBackoff:
    def test_succeeds_on_first_attempt(self):
        call_count = 0

        @retry_with_exponential_backoff(max_attempts=3, min_wait=0.01, max_wait=0.1)
        def always_succeeds():
            nonlocal call_count
            call_count += 1
            return "ok"

        result = always_succeeds()
        assert result == "ok"
        assert call_count == 1

    def test_retries_on_failure_then_succeeds(self):
        attempts = []

        @retry_with_exponential_backoff(max_attempts=3, min_wait=0.01, max_wait=0.1)
        def fails_twice():
            attempts.append(1)
            if len(attempts) < 3:
                raise ValueError("transient error")
            return "recovered"

        result = fails_twice()
        assert result == "recovered"
        assert len(attempts) == 3

    def test_raises_after_max_attempts(self):
        @retry_with_exponential_backoff(max_attempts=3, min_wait=0.01, max_wait=0.1)
        def always_fails():
            raise RuntimeError("permanent failure")

        with pytest.raises(RuntimeError, match="permanent failure"):
            always_fails()


@pytest.mark.asyncio
class TestAsyncRetryWithExponentialBackoff:
    async def test_async_succeeds_on_first_attempt(self):
        @async_retry_with_exponential_backoff(max_attempts=3, min_wait=0.01, max_wait=0.1)
        async def always_succeeds():
            return "ok"

        result = await always_succeeds()
        assert result == "ok"

    async def test_async_retries_on_failure_then_succeeds(self):
        attempts = []

        @async_retry_with_exponential_backoff(max_attempts=3, min_wait=0.01, max_wait=0.1)
        async def fails_twice():
            attempts.append(1)
            if len(attempts) < 3:
                raise ValueError("transient")
            return "recovered"

        result = await fails_twice()
        assert result == "recovered"
        assert len(attempts) == 3

    async def test_async_raises_after_max_attempts(self):
        @async_retry_with_exponential_backoff(max_attempts=2, min_wait=0.01, max_wait=0.05)
        async def always_fails():
            raise ConnectionError("no connection")

        with pytest.raises(ConnectionError):
            await always_fails()


# =============================================================================
# Circuit Breaker tests
# =============================================================================


class TestCircuitBreaker:
    def _make_cb(self, threshold: int = 3, recovery_timeout: int = 1) -> CircuitBreaker:
        return CircuitBreaker(
            name=f"test-cb-{id(self)}",
            failure_threshold=threshold,
            recovery_timeout=recovery_timeout,
        )

    def test_starts_in_closed_state(self):
        cb = self._make_cb()
        assert cb.state == CircuitState.CLOSED

    def test_opens_after_threshold_failures(self):
        cb = self._make_cb(threshold=3)
        for _ in range(3):
            try:
                cb.call(lambda: (_ for _ in ()).throw(RuntimeError("fail")))
            except RuntimeError:
                pass
        assert cb.state == CircuitState.OPEN

    def test_raises_when_open(self):
        cb = self._make_cb(threshold=2)
        for _ in range(2):
            try:
                cb.call(lambda: (_ for _ in ()).throw(ValueError("fail")))
            except ValueError:
                pass

        assert cb.state == CircuitState.OPEN
        with pytest.raises(CircuitBreakerOpenError):
            cb.call(lambda: "should not run")

    def test_half_open_allows_probe_after_recovery_timeout(self):
        cb = self._make_cb(threshold=2, recovery_timeout=0)
        for _ in range(2):
            try:
                cb.call(lambda: (_ for _ in ()).throw(RuntimeError("fail")))
            except RuntimeError:
                pass

        assert cb.state == CircuitState.OPEN
        # With recovery_timeout=0, next call should transition to HALF_OPEN
        time.sleep(0.05)
        result = cb.call(lambda: "probe success")
        assert result == "probe success"
        assert cb.state == CircuitState.CLOSED

    def test_closes_after_success_in_half_open(self):
        cb = self._make_cb(threshold=2, recovery_timeout=0)
        for _ in range(2):
            try:
                cb.call(lambda: (_ for _ in ()).throw(RuntimeError("x")))
            except RuntimeError:
                pass

        time.sleep(0.05)
        cb.call(lambda: "ok")
        assert cb.state == CircuitState.CLOSED
        assert cb.failure_count == 0


@pytest.mark.asyncio
class TestCircuitBreakerAsync:
    async def test_async_call_succeeds(self):
        cb = CircuitBreaker(name="async-test", failure_threshold=3, recovery_timeout=60)

        async def good_func():
            return "async_ok"

        result = await cb.async_call(good_func)
        assert result == "async_ok"

    async def test_async_call_opens_on_failures(self):
        cb = CircuitBreaker(name="async-fail-test", failure_threshold=2, recovery_timeout=60)

        async def bad_func():
            raise TimeoutError("timeout")

        for _ in range(2):
            with pytest.raises(TimeoutError):
                await cb.async_call(bad_func)

        assert cb.state == CircuitState.OPEN

        with pytest.raises(CircuitBreakerOpenError):
            await cb.async_call(bad_func)


class TestCircuitBreakerRegistry:
    def test_get_or_create_returns_same_instance(self):
        cb1 = CircuitBreakerRegistry.get_or_create("my-service")
        cb2 = CircuitBreakerRegistry.get_or_create("my-service")
        assert cb1 is cb2

    def test_different_names_return_different_instances(self):
        cb1 = CircuitBreakerRegistry.get_or_create("service-a")
        cb2 = CircuitBreakerRegistry.get_or_create("service-b")
        assert cb1 is not cb2
