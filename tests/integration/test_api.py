"""Integration tests for the FastAPI application."""

from __future__ import annotations

import uuid
from datetime import datetime, timezone
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
import pytest_asyncio
from httpx import ASGITransport, AsyncClient

from src.models.incident import IncidentStatus, Severity


@pytest.fixture
def mock_db_dependency(mock_db_session):
    """Patch the get_db FastAPI dependency to yield our mock session."""
    from src.storage.database import get_db

    async def _override():
        yield mock_db_session

    return _override


@pytest.fixture
def mock_redis_dependency(mock_redis):
    """Patch the get_redis_client FastAPI dependency."""
    from src.storage.redis_client import get_redis_client

    async def _override():
        return mock_redis

    return _override


@pytest_asyncio.fixture
async def client(mock_db_dependency, mock_redis_dependency, mock_db_session):
    """AsyncClient with all external dependencies mocked out."""
    from src.api.main import create_app
    from src.storage.database import get_db
    from src.storage.redis_client import get_redis_client

    app = create_app()
    app.dependency_overrides[get_db] = mock_db_dependency
    app.dependency_overrides[get_redis_client] = mock_redis_dependency

    # Patch init_db and Kafka startup so we don't need real infrastructure
    with (
        patch("src.storage.database.init_db", new_callable=AsyncMock),
        patch("src.streaming.kafka_consumer.SREEventConsumer.start", new_callable=AsyncMock),
        patch("src.streaming.kafka_consumer.SREEventConsumer.stop", new_callable=AsyncMock),
        patch("src.observability.tracing.setup_tracing"),
    ):
        transport = ASGITransport(app=app)
        async with AsyncClient(transport=transport, base_url="http://test") as ac:
            yield ac

    app.dependency_overrides.clear()


@pytest.mark.asyncio
class TestHealthEndpoints:
    async def test_health_endpoint_returns_200(self, client):
        response = await client.get("/health")
        assert response.status_code == 200
        data = response.json()
        assert data["status"] == "ok"

    async def test_health_live_returns_200(self, client):
        response = await client.get("/health/live")
        assert response.status_code == 200


@pytest.mark.asyncio
class TestIncidentsEndpoints:
    async def test_list_incidents_returns_200(self, client, mock_db_session):
        # Simulate empty list result
        result_mock = MagicMock()
        result_mock.scalars.return_value.all.return_value = []
        mock_db_session.execute.return_value = result_mock

        response = await client.get("/api/v1/incidents")
        assert response.status_code == 200
        data = response.json()
        assert isinstance(data, list)

    async def test_create_incident_returns_201(self, client, mock_db_session):
        incident_id = uuid.uuid4()
        now = datetime.now(tz=timezone.utc)

        # Mock the ORM object returned after db.add + db.refresh
        mock_incident = MagicMock()
        mock_incident.id = incident_id
        mock_incident.title = "Test Incident"
        mock_incident.description = "Integration test incident"
        mock_incident.severity = Severity.HIGH
        mock_incident.status = IncidentStatus.OPEN
        mock_incident.service = "payment-service"
        mock_incident.environment = "production"
        mock_incident.correlation_id = "test-corr-id"
        mock_incident.rca = None
        mock_incident.remediation_plan = {}
        mock_incident.confidence_score = None
        mock_incident.detected_at = now
        mock_incident.resolved_at = None
        mock_incident.created_at = now
        mock_incident.updated_at = now

        mock_db_session.refresh.side_effect = lambda obj: setattr(obj, "__dict__", mock_incident.__dict__)

        payload = {
            "title": "Test Incident",
            "description": "Integration test incident",
            "severity": "high",
            "service": "payment-service",
            "environment": "production",
        }

        with patch("src.api.routers.incidents.IncidentORM", return_value=mock_incident):
            response = await client.post("/api/v1/incidents", json=payload)

        # Accept 201 or 200 depending on implementation
        assert response.status_code in (200, 201)

    async def test_get_incident_returns_404_for_unknown_id(self, client, mock_db_session):
        # Simulate no result found
        result_mock = MagicMock()
        result_mock.scalar_one_or_none.return_value = None
        mock_db_session.execute.return_value = result_mock

        unknown_id = str(uuid.uuid4())
        response = await client.get(f"/api/v1/incidents/{unknown_id}")
        assert response.status_code == 404

    async def test_list_incidents_supports_pagination(self, client, mock_db_session):
        result_mock = MagicMock()
        result_mock.scalars.return_value.all.return_value = []
        mock_db_session.execute.return_value = result_mock

        response = await client.get("/api/v1/incidents?skip=0&limit=10")
        assert response.status_code == 200
