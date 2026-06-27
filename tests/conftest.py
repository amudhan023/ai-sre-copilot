"""Shared pytest fixtures for AI SRE Copilot tests."""

from __future__ import annotations

import asyncio
import uuid
from datetime import datetime, timezone
from typing import AsyncGenerator
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
import pytest_asyncio

from src.models.incident import EventType, IncidentContext, RawEvent, Severity


# ---------------------------------------------------------------------------
# Event loop
# ---------------------------------------------------------------------------
@pytest.fixture(scope="session")
def event_loop():
    """Session-scoped event loop so async fixtures share the same loop."""
    policy = asyncio.get_event_loop_policy()
    loop = policy.new_event_loop()
    yield loop
    loop.close()


# ---------------------------------------------------------------------------
# Settings override
# ---------------------------------------------------------------------------
@pytest.fixture(autouse=True)
def mock_settings(monkeypatch):
    """Override settings with safe test values before each test."""
    monkeypatch.setenv("APP_SECRET_KEY", "test-secret-key-that-is-long-enough-32chars")
    monkeypatch.setenv("APP_ENV", "development")
    monkeypatch.setenv("OPENAI_API_KEY", "sk-test-fake-key")
    monkeypatch.setenv("LANGCHAIN_API_KEY", "ls__test-fake-key")
    monkeypatch.setenv("DATABASE_URL", "postgresql+asyncpg://sre_user:sre_password@localhost:5432/sre_copilot_test")
    monkeypatch.setenv("REDIS_URL", "redis://localhost:6379/1")
    monkeypatch.setenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
    monkeypatch.setenv("LANGCHAIN_TRACING_V2", "false")

    # Clear LRU cache so settings are re-read
    from src.config.settings import get_settings
    get_settings.cache_clear()

    yield

    get_settings.cache_clear()


# ---------------------------------------------------------------------------
# Redis mock
# ---------------------------------------------------------------------------
@pytest.fixture
def mock_redis():
    """AsyncMock of the RedisClient with sensible defaults."""
    client = AsyncMock()
    client.get.return_value = None
    client.set.return_value = True
    client.delete.return_value = 1
    client.exists.return_value = False
    client.ping.return_value = True
    client.get_json.return_value = None
    client.set_json.return_value = True
    client.acquire_lock.return_value = True
    client.release_lock.return_value = True
    client.health_check.return_value = True
    return client


# ---------------------------------------------------------------------------
# Database session mock
# ---------------------------------------------------------------------------
@pytest.fixture
def mock_db_session():
    """AsyncMock of SQLAlchemy AsyncSession."""
    session = AsyncMock()
    session.execute.return_value = MagicMock(scalars=MagicMock(return_value=MagicMock(all=MagicMock(return_value=[]))))
    session.commit.return_value = None
    session.rollback.return_value = None
    session.close.return_value = None
    session.add.return_value = None
    session.refresh.return_value = None
    return session


# ---------------------------------------------------------------------------
# Sample data fixtures
# ---------------------------------------------------------------------------
@pytest.fixture
def sample_raw_event() -> RawEvent:
    """A single ALERT-type raw event for payment-service."""
    return RawEvent(
        id=uuid.uuid4(),
        event_type=EventType.ALERT,
        source="prometheus",
        service="payment-service",
        environment="production",
        payload={
            "alert_name": "HighLatency",
            "severity": "high",
            "summary": "p99 latency exceeded 2000ms for payment-service",
            "labels": {"service": "payment-service", "env": "production"},
            "value": 2457.3,
        },
        event_time=datetime.now(tz=timezone.utc),
        kafka_topic="alerts",
        kafka_offset=42,
    )


@pytest.fixture
def sample_incident_context(sample_raw_event) -> IncidentContext:
    """Realistic IncidentContext for payment-service HIGH severity."""
    log_event = RawEvent(
        id=uuid.uuid4(),
        event_type=EventType.LOG,
        source="fluentd",
        service="payment-service",
        environment="production",
        payload={
            "level": "ERROR",
            "message": "Timeout waiting for database connection",
            "logger": "payment.db.pool",
            "stack_trace": "ConnectionPoolTimeoutError: pool exhausted after 30s",
        },
        event_time=datetime.now(tz=timezone.utc),
        kafka_topic="logs",
        kafka_offset=101,
    )

    metric_event = RawEvent(
        id=uuid.uuid4(),
        event_type=EventType.METRIC,
        source="prometheus",
        service="payment-service",
        environment="production",
        payload={
            "metric_name": "http_request_duration_p99",
            "value": 2457.3,
            "unit": "ms",
            "is_anomaly": True,
            "threshold": 500.0,
        },
        event_time=datetime.now(tz=timezone.utc),
        kafka_topic="metrics",
        kafka_offset=77,
    )

    return IncidentContext(
        correlation_id="test-correlation-id-" + str(uuid.uuid4())[:8],
        title="High latency detected in payment-service",
        severity=Severity.HIGH,
        service="payment-service",
        environment="production",
        events=[sample_raw_event, log_event, metric_event],
        alert_count=1,
        error_rate=0.34,
        latency_p99=2457.3,
        affected_services=["payment-service", "order-service"],
        deployment_id=None,
        detected_at=datetime.now(tz=timezone.utc),
        metadata={"window_size_minutes": 5, "region": "us-east-1"},
    )


# ---------------------------------------------------------------------------
# OpenAI mock
# ---------------------------------------------------------------------------
@pytest.fixture
def mock_openai():
    """Patch OpenAI client to avoid real API calls in tests."""
    mock_response = MagicMock()
    mock_response.choices = [
        MagicMock(
            message=MagicMock(
                content='{"findings": {"summary": "Test analysis result"}, "confidence": 0.85}'
            )
        )
    ]
    mock_response.usage = MagicMock(total_tokens=150)

    with patch("openai.AsyncOpenAI") as mock_client_class:
        mock_client = AsyncMock()
        mock_client.chat.completions.create.return_value = mock_response
        mock_client_class.return_value = mock_client

        with patch("langchain_openai.ChatOpenAI") as mock_llm_class:
            mock_llm = AsyncMock()
            mock_llm.ainvoke.return_value = MagicMock(
                content='{"findings": {"summary": "Test"}, "confidence": 0.85}',
                usage_metadata={"total_tokens": 150},
            )
            mock_llm_class.return_value = mock_llm
            yield mock_llm
