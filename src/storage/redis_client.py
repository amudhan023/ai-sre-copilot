"""Async Redis client with helpers for locking, JSON, lists, and pubsub."""

import json
from typing import Any

import structlog
import redis.asyncio as aioredis
from redis.asyncio import Redis

from src.config.settings import get_settings

logger = structlog.get_logger(__name__)

_client: Redis | None = None


class RedisClient:
    def __init__(self, client: Redis) -> None:
        self._r = client

    # ------------------------------------------------------------------
    # Basic key operations
    # ------------------------------------------------------------------

    async def get(self, key: str) -> str | None:
        return await self._r.get(key)

    async def set(self, key: str, value: str, ttl: int | None = None) -> bool:
        return await self._r.set(key, value, ex=ttl)

    async def delete(self, *keys: str) -> int:
        return await self._r.delete(*keys)

    async def exists(self, key: str) -> bool:
        return bool(await self._r.exists(key))

    async def expire(self, key: str, ttl: int) -> bool:
        return await self._r.expire(key, ttl)

    # ------------------------------------------------------------------
    # Distributed lock
    # ------------------------------------------------------------------

    async def acquire_lock(self, key: str, ttl: int = 30) -> bool:
        """Acquire a distributed lock. Returns True if lock was acquired."""
        lock_key = f"lock:{key}"
        result = await self._r.set(lock_key, "1", ex=ttl, nx=True)
        return result is True

    async def release_lock(self, key: str) -> None:
        await self._r.delete(f"lock:{key}")

    # ------------------------------------------------------------------
    # JSON helpers
    # ------------------------------------------------------------------

    async def get_json(self, key: str) -> Any | None:
        raw = await self._r.get(key)
        if raw is None:
            return None
        return json.loads(raw)

    async def set_json(self, key: str, value: Any, ttl: int | None = None) -> bool:
        return await self._r.set(key, json.dumps(value, default=str), ex=ttl)

    # ------------------------------------------------------------------
    # List operations
    # ------------------------------------------------------------------

    async def lpush(self, key: str, *values: str) -> int:
        return await self._r.lpush(key, *values)

    async def lrange(self, key: str, start: int = 0, end: int = -1) -> list[str]:
        return await self._r.lrange(key, start, end)

    async def llen(self, key: str) -> int:
        return await self._r.llen(key)

    # ------------------------------------------------------------------
    # Pub/Sub
    # ------------------------------------------------------------------

    async def publish(self, channel: str, message: str) -> int:
        return await self._r.publish(channel, message)

    def subscribe(self) -> aioredis.client.PubSub:
        return self._r.pubsub()

    # ------------------------------------------------------------------
    # Health
    # ------------------------------------------------------------------

    async def health_check(self) -> bool:
        try:
            return await self._r.ping()
        except Exception as exc:
            logger.error("redis.health_check.failed", error=str(exc))
            return False


def _build_client() -> Redis:
    settings = get_settings()
    return aioredis.from_url(
        settings.redis.url,
        max_connections=settings.redis.max_connections,
        decode_responses=settings.redis.decode_responses,
    )


def get_redis_client() -> RedisClient:
    """FastAPI dependency / module-level singleton accessor."""
    global _client
    if _client is None:
        _client = _build_client()
    return RedisClient(_client)


async def close_redis() -> None:
    global _client
    if _client is not None:
        await _client.aclose()
        _client = None
    logger.info("redis.closed")
