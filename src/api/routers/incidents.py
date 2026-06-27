"""Incident management endpoints with workflow trigger and real-time streaming."""

from __future__ import annotations

import asyncio
import json
import uuid
from datetime import datetime
from typing import Any

import structlog
from fastapi import APIRouter, Depends, HTTPException, Query, WebSocket, WebSocketDisconnect, status
from pydantic import BaseModel
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from src.models.incident import (
    IncidentContext,
    IncidentCreate,
    IncidentORM,
    IncidentRead,
    IncidentStatus,
    RawEvent,
    Severity,
)
from src.storage.database import get_db
from src.storage.redis_client import RedisClient, get_redis_client
from src.workflows.graph import get_workflow
from src.workflows.state import create_initial_state

logger = structlog.get_logger(__name__)

router = APIRouter(prefix="/incidents", tags=["incidents"])


class ApprovalRequest(BaseModel):
    approved: bool
    approved_by: str
    notes: str = ""


# ---------------------------------------------------------------------------
# POST /incidents — create and trigger workflow
# ---------------------------------------------------------------------------


@router.post("", response_model=IncidentRead, status_code=status.HTTP_201_CREATED)
async def create_incident(
    payload: IncidentCreate,
    db: AsyncSession = Depends(get_db),
    redis: RedisClient = Depends(get_redis_client),
) -> IncidentORM:
    incident = IncidentORM(
        title=payload.title,
        description=payload.description,
        severity=payload.severity,
        service=payload.service,
        environment=payload.environment,
        correlation_id=payload.correlation_id or str(uuid.uuid4()),
        raw_events=payload.raw_events,
        detected_at=datetime.utcnow(),
        status=IncidentStatus.INVESTIGATING,
    )
    db.add(incident)
    await db.flush()

    context = IncidentContext(
        correlation_id=str(incident.correlation_id),
        title=incident.title,
        severity=Severity(incident.severity),
        service=incident.service,
        environment=incident.environment,
        detected_at=incident.detected_at,
    )
    initial_state = create_initial_state(context)

    asyncio.create_task(_run_workflow(str(incident.id), initial_state, redis))

    logger.info("incident.created", incident_id=str(incident.id), service=payload.service)
    return incident


async def _run_workflow(
    incident_id: str, initial_state: dict[str, Any], redis: RedisClient
) -> None:
    try:
        workflow = get_workflow()
        config = {"configurable": {"thread_id": incident_id}}
        async for step_output in workflow.astream(initial_state, config=config):
            await redis.publish(
                f"incident:{incident_id}:updates",
                json.dumps({"step": list(step_output.keys()), "data": step_output}, default=str),
            )
        logger.info("workflow.completed", incident_id=incident_id)
    except Exception as exc:
        logger.error("workflow.failed", incident_id=incident_id, error=str(exc))
        await redis.publish(
            f"incident:{incident_id}:updates",
            json.dumps({"error": str(exc)}),
        )


# ---------------------------------------------------------------------------
# GET /incidents — list with pagination and filters
# ---------------------------------------------------------------------------


@router.get("", response_model=list[IncidentRead])
async def list_incidents(
    skip: int = Query(default=0, ge=0),
    limit: int = Query(default=20, ge=1, le=100),
    status_filter: IncidentStatus | None = Query(default=None, alias="status"),
    severity: Severity | None = None,
    service: str | None = None,
    db: AsyncSession = Depends(get_db),
) -> list[IncidentORM]:
    query = select(IncidentORM).order_by(IncidentORM.created_at.desc()).offset(skip).limit(limit)
    if status_filter:
        query = query.where(IncidentORM.status == status_filter)
    if severity:
        query = query.where(IncidentORM.severity == severity)
    if service:
        query = query.where(IncidentORM.service == service)

    result = await db.execute(query)
    return list(result.scalars().all())


# ---------------------------------------------------------------------------
# GET /incidents/{id}
# ---------------------------------------------------------------------------


@router.get("/{incident_id}", response_model=IncidentRead)
async def get_incident(
    incident_id: uuid.UUID,
    db: AsyncSession = Depends(get_db),
) -> IncidentORM:
    result = await db.execute(select(IncidentORM).where(IncidentORM.id == incident_id))
    incident = result.scalar_one_or_none()
    if not incident:
        raise HTTPException(status_code=404, detail="Incident not found")
    return incident


# ---------------------------------------------------------------------------
# PATCH /incidents/{id}/approve
# ---------------------------------------------------------------------------


@router.patch("/{incident_id}/approve", response_model=IncidentRead)
async def approve_incident(
    incident_id: uuid.UUID,
    body: ApprovalRequest,
    db: AsyncSession = Depends(get_db),
    redis: RedisClient = Depends(get_redis_client),
) -> IncidentORM:
    result = await db.execute(select(IncidentORM).where(IncidentORM.id == incident_id))
    incident = result.scalar_one_or_none()
    if not incident:
        raise HTTPException(status_code=404, detail="Incident not found")
    if incident.status != IncidentStatus.PENDING_APPROVAL:
        raise HTTPException(
            status_code=400,
            detail=f"Incident is in status '{incident.status}', not pending_approval",
        )

    incident.status = IncidentStatus.REMEDIATING if body.approved else IncidentStatus.OPEN

    approval_msg = json.dumps({
        "approved": body.approved,
        "approved_by": body.approved_by,
        "notes": body.notes,
    })
    await redis.publish(f"approval:{incident_id}", approval_msg)

    logger.info(
        "incident.approval",
        incident_id=str(incident_id),
        approved=body.approved,
        by=body.approved_by,
    )
    return incident


# ---------------------------------------------------------------------------
# POST /incidents/{id}/simulate — synthetic incident for testing
# ---------------------------------------------------------------------------


@router.post("/{incident_id}/simulate", status_code=status.HTTP_202_ACCEPTED)
async def simulate_incident(
    incident_id: uuid.UUID,
    db: AsyncSession = Depends(get_db),
    redis: RedisClient = Depends(get_redis_client),
) -> dict[str, str]:
    result = await db.execute(select(IncidentORM).where(IncidentORM.id == incident_id))
    incident = result.scalar_one_or_none()
    if not incident:
        raise HTTPException(status_code=404, detail="Incident not found")

    context = IncidentContext(
        correlation_id=str(incident.correlation_id or uuid.uuid4()),
        title=incident.title,
        severity=Severity(incident.severity),
        service=incident.service,
        environment=incident.environment,
        detected_at=incident.detected_at or datetime.utcnow(),
        events=[
            RawEvent(
                event_type="metric",
                source="prometheus",
                service=incident.service,
                payload={"error_rate": 0.42, "latency_p99_ms": 4500},
                event_time=datetime.utcnow(),
            ),
            RawEvent(
                event_type="log",
                source="fluentd",
                service=incident.service,
                payload={
                    "level": "ERROR",
                    "message": "Database connection pool exhausted",
                    "exception_type": "PoolTimeoutError",
                },
                event_time=datetime.utcnow(),
            ),
        ],
        error_rate=0.42,
        latency_p99=4500.0,
    )
    initial_state = create_initial_state(context)
    asyncio.create_task(_run_workflow(str(incident_id), initial_state, redis))

    return {"status": "simulation_started", "incident_id": str(incident_id)}


# ---------------------------------------------------------------------------
# WebSocket /incidents/{id}/stream
# ---------------------------------------------------------------------------


@router.websocket("/{incident_id}/stream")
async def stream_incident_updates(
    websocket: WebSocket,
    incident_id: uuid.UUID,
    redis: RedisClient = Depends(get_redis_client),
) -> None:
    await websocket.accept()
    channel = f"incident:{incident_id}:updates"
    pubsub = redis.subscribe()
    await pubsub.subscribe(channel)
    logger.info("websocket.connected", incident_id=str(incident_id))

    try:
        while True:
            msg = await asyncio.wait_for(
                pubsub.get_message(ignore_subscribe_messages=True), timeout=30.0
            )
            if msg and msg.get("type") == "message":
                await websocket.send_text(msg["data"])
    except asyncio.TimeoutError:
        await websocket.send_json({"heartbeat": True})
    except WebSocketDisconnect:
        logger.info("websocket.disconnected", incident_id=str(incident_id))
    except Exception as exc:
        logger.error("websocket.error", incident_id=str(incident_id), error=str(exc))
    finally:
        await pubsub.unsubscribe(channel)
