"""Health check endpoints for liveness and readiness probes."""

from __future__ import annotations

from typing import Any

import structlog
from fastapi import APIRouter, Depends, Response, status
from sqlalchemy.ext.asyncio import AsyncSession

from src.storage.database import get_db, health_check as db_health_check
from src.storage.redis_client import RedisClient, get_redis_client

logger = structlog.get_logger(__name__)

router = APIRouter(prefix="/health", tags=["health"])


@router.get("")
async def liveness() -> dict[str, str]:
    return {"status": "ok"}


@router.get("/live")
async def liveness_probe() -> dict[str, str]:
    return {"status": "alive"}


@router.get("/ready")
async def readiness_probe(
    response: Response,
    db: AsyncSession = Depends(get_db),
    redis: RedisClient = Depends(get_redis_client),
) -> dict[str, Any]:
    checks: dict[str, Any] = {}

    db_ok = await db_health_check()
    checks["database"] = "ok" if db_ok else "unavailable"

    redis_ok = await redis.health_check()
    checks["redis"] = "ok" if redis_ok else "unavailable"

    all_ok = all(v == "ok" for v in checks.values())

    if not all_ok:
        response.status_code = status.HTTP_503_SERVICE_UNAVAILABLE
        logger.warning("health.readiness.unhealthy", checks=checks)

    return {"status": "ready" if all_ok else "degraded", "checks": checks}
