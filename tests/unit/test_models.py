"""Unit tests for Pydantic domain models."""

from __future__ import annotations

import uuid
from datetime import datetime, timezone

import pytest

from src.models.incident import (
    EventType,
    Hypothesis,
    IncidentContext,
    RawEvent,
    RemediationPlan,
    RemediationStep,
    Severity,
)


class TestSeverityEnum:
    def test_severity_enum_values(self):
        assert Severity.CRITICAL == "critical"
        assert Severity.HIGH == "high"
        assert Severity.MEDIUM == "medium"
        assert Severity.LOW == "low"
        assert Severity.INFO == "info"

    def test_severity_is_string(self):
        assert isinstance(Severity.HIGH, str)


class TestRawEvent:
    def test_raw_event_validation(self):
        event = RawEvent(
            event_type=EventType.ALERT,
            source="prometheus",
            service="api-gateway",
            payload={"alert": "HighCPU"},
            event_time=datetime.now(tz=timezone.utc),
        )
        assert event.service == "api-gateway"
        assert event.event_type == EventType.ALERT
        assert isinstance(event.id, uuid.UUID)

    def test_raw_event_has_default_environment(self):
        event = RawEvent(
            event_type=EventType.LOG,
            source="fluentd",
            service="auth-service",
            payload={},
            event_time=datetime.now(tz=timezone.utc),
        )
        assert event.environment == "production"

    def test_raw_event_id_is_auto_generated(self):
        e1 = RawEvent(
            event_type=EventType.METRIC,
            source="prom",
            service="svc",
            payload={},
            event_time=datetime.now(tz=timezone.utc),
        )
        e2 = RawEvent(
            event_type=EventType.METRIC,
            source="prom",
            service="svc",
            payload={},
            event_time=datetime.now(tz=timezone.utc),
        )
        assert e1.id != e2.id


class TestIncidentContext:
    def test_correlation_id_generated_automatically(self):
        ctx = IncidentContext(
            title="Test incident",
            severity=Severity.HIGH,
            service="payment-service",
        )
        assert ctx.correlation_id
        assert len(ctx.correlation_id) > 0

    def test_adds_service_to_affected_services_if_missing(self):
        ctx = IncidentContext(
            title="Latency spike",
            severity=Severity.MEDIUM,
            service="checkout-service",
            affected_services=["order-service"],
        )
        assert "checkout-service" in ctx.affected_services
        assert ctx.affected_services[0] == "checkout-service"

    def test_service_not_duplicated_if_already_in_affected_services(self):
        ctx = IncidentContext(
            title="Latency spike",
            severity=Severity.MEDIUM,
            service="checkout-service",
            affected_services=["checkout-service", "payment-service"],
        )
        count = ctx.affected_services.count("checkout-service")
        assert count == 1

    def test_default_environment_is_production(self):
        ctx = IncidentContext(
            title="Test",
            severity=Severity.LOW,
            service="svc",
        )
        assert ctx.environment == "production"

    def test_events_default_to_empty_list(self):
        ctx = IncidentContext(
            title="Test",
            severity=Severity.LOW,
            service="svc",
        )
        assert ctx.events == []


class TestRemediationPlan:
    def test_remediation_plan_steps_default_empty(self):
        plan = RemediationPlan(incident_id=uuid.uuid4())
        assert plan.steps == []

    def test_remediation_plan_requires_approval_by_default(self):
        plan = RemediationPlan(incident_id=uuid.uuid4())
        assert plan.requires_approval is True

    def test_remediation_step_risk_defaults_to_low(self):
        step = RemediationStep(order=1, action="Restart pods")
        assert step.risk_level == Severity.LOW

    def test_remediation_step_with_command(self):
        step = RemediationStep(
            order=1,
            action="Scale up deployment",
            command="kubectl scale deployment payment-api --replicas=5",
            is_automated=True,
            risk_level=Severity.MEDIUM,
        )
        assert step.command is not None
        assert step.is_automated is True


class TestHypothesis:
    def test_hypothesis_confidence_bounded(self):
        h = Hypothesis(
            description="Database connection pool exhausted",
            confidence=0.87,
            agent_source="metrics-agent",
        )
        assert 0.0 <= h.confidence <= 1.0

    def test_hypothesis_invalid_confidence_raises(self):
        with pytest.raises(Exception):
            Hypothesis(
                description="Bad hypothesis",
                confidence=1.5,  # > 1.0 — invalid
                agent_source="rca-agent",
            )
