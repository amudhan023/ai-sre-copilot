"""Idempotency utilities for preventing duplicate incident processing."""

from __future__ import annotations

import hashlib
import json
from contextlib import asynccontextmanager
from typing import Any, AsyncGenerator

import structlog

from src.storage.redis_client import get_redis_client

logger = structlog.get_logger(__name__)

_PROCESSED_PREFIX = "idempotency:processed:"
_RESULT_PREFIX = "idempotency:result:"


class IdempotencyStore:
    def __init__(self) -> None:
        self._redis = get_redis_client()

    async def is_processed(self, key: str) -> bool:
        return await self._redis.exists(f"{_PROCESSED_PREFIX}{key}")

    async def mark_processed(self, key: str, ttl: int = 86400) -> None:
        await self._redis.set(f"{_PROCESSED_PREFIX}{key}", "1", ttl=ttl)
        logger.debug("idempotency.marked_processed", key=key)

    async def get_result(self, key: str) -> dict[str, Any] | None:
        return await self._redis.get_json(f"{_RESULT_PREFIX}{key}")

    async def store_result(self, key: str, result: dict[str, Any], ttl: int = 86400) -> None:
        await self._redis.set_json(f"{_RESULT_PREFIX}{key}", result, ttl=ttl)
        logger.debug("idempotency.result_stored", key=key)


@asynccontextmanager
async def idempotent_operation(
    key: str,
    store: IdempotencyStore | None = None,
    ttl: int = 86400,
) -> AsyncGenerator[dict[str, Any] | None, None]:
    """Async context manager that skips execution if the key was already processed.

    Usage:
        async with idempotent_operation(key) as cached:
            if cached is not None:
                return cached
            result = await do_work()
            # store result on the store manually after yield
    """
    s = store or IdempotencyStore()
    if await s.is_processed(key):
        cached = await s.get_result(key)
        logger.info("idempotency.cache_hit", key=key)
        yield cached
        return

    yield None
    await s.mark_processed(key, ttl=ttl)


def generate_incident_key(correlation_id: str, event_hash: str) -> str:
    """Produce a stable idempotency key from correlation ID + event content hash."""
    raw = f"{correlation_id}:{event_hash}"
    return hashlib.sha256(raw.encode()).hexdigest()


def hash_events(events: list[dict[str, Any]]) -> str:
    """Deterministic hash of a list of event payloads."""
    serialized = json.dumps(events, sort_keys=True, default=str)
    return hashlib.sha256(serialized.encode()).hexdigest()
