"""Retry utilities with exponential backoff and jitter via tenacity."""

from __future__ import annotations

import asyncio
import time
from dataclasses import dataclass, field
from typing import Any, Callable, TypeVar

import structlog
from tenacity import (
    RetryCallState,
    retry,
    retry_if_exception_type,
    stop_after_attempt,
    wait_exponential,
    wait_random,
    before_sleep_log,
    after_log,
)

logger = structlog.get_logger(__name__)

F = TypeVar("F", bound=Callable[..., Any])


@dataclass
class RetryStats:
    attempts: int = 0
    total_time: float = 0.0
    last_error: str | None = None


def _make_before_sleep(name: str) -> Callable[[RetryCallState], None]:
    def _log(retry_state: RetryCallState) -> None:
        exc = retry_state.outcome.exception() if retry_state.outcome else None
        logger.warning(
            "retry.attempt",
            func=name,
            attempt=retry_state.attempt_number,
            error=str(exc) if exc else None,
            wait_seconds=retry_state.next_action.sleep if retry_state.next_action else None,
        )

    return _log


def retry_with_exponential_backoff(
    max_attempts: int = 3,
    min_wait: float = 1.0,
    max_wait: float = 30.0,
    reraise: bool = True,
    exception_types: tuple[type[Exception], ...] = (Exception,),
) -> Callable[[F], F]:
    """Decorator factory for sync functions."""

    def decorator(func: F) -> F:
        wrapped = retry(
            stop=stop_after_attempt(max_attempts),
            wait=wait_exponential(multiplier=1, min=min_wait, max=max_wait) + wait_random(0, 1),
            retry=retry_if_exception_type(exception_types),
            reraise=reraise,
            before_sleep=_make_before_sleep(func.__name__),
        )(func)
        return wrapped  # type: ignore[return-value]

    return decorator


def async_retry_with_exponential_backoff(
    max_attempts: int = 3,
    min_wait: float = 1.0,
    max_wait: float = 30.0,
    reraise: bool = True,
    exception_types: tuple[type[Exception], ...] = (Exception,),
) -> Callable[[F], F]:
    """Decorator factory for async functions."""

    def decorator(func: F) -> F:
        wrapped = retry(
            stop=stop_after_attempt(max_attempts),
            wait=wait_exponential(multiplier=1, min=min_wait, max=max_wait) + wait_random(0, 1),
            retry=retry_if_exception_type(exception_types),
            reraise=reraise,
            before_sleep=_make_before_sleep(func.__name__),
        )(func)
        return wrapped  # type: ignore[return-value]

    return decorator


async def retry_async_call(
    coro_factory: Callable[[], Any],
    max_attempts: int = 3,
    min_wait: float = 1.0,
    max_wait: float = 30.0,
) -> tuple[Any, RetryStats]:
    """Imperatively retry an async callable, returning (result, stats)."""
    stats = RetryStats()
    wait = min_wait
    start = time.monotonic()

    for attempt in range(1, max_attempts + 1):
        stats.attempts = attempt
        try:
            result = await coro_factory()
            stats.total_time = time.monotonic() - start
            return result, stats
        except Exception as exc:
            stats.last_error = str(exc)
            if attempt == max_attempts:
                stats.total_time = time.monotonic() - start
                raise
            logger.warning("retry.async_call", attempt=attempt, error=str(exc), wait=wait)
            await asyncio.sleep(min(wait, max_wait))
            wait *= 2

    raise RuntimeError("unreachable")
