"""Unit tests for LangGraph workflow state."""

from __future__ import annotations

import uuid
from datetime import datetime, timezone

import pytest

from src.models.incident import IncidentContext, Severity
from src.workflows.state import WorkflowState, create_initial_state


class TestCreateInitialState:
    def _make_context(self) -> IncidentContext:
        return IncidentContext(
            correlation_id="corr-" + str(uuid.uuid4())[:8],
            title="Payment service latency spike",
            severity=Severity.HIGH,
            service="payment-service",
            environment="production",
            detected_at=datetime.now(tz=timezone.utc),
        )

    def test_create_initial_state_sets_correct_fields(self):
        ctx = self._make_context()
        state = create_initial_state(ctx)

        assert state["correlation_id"] == ctx.correlation_id
        assert state["service"] == "payment-service"
        assert state["severity"] == Severity.HIGH

    def test_initial_state_status_is_open(self):
        ctx = self._make_context()
        state = create_initial_state(ctx)
        assert state["status"] == "open"

    def test_initial_state_has_empty_analyses(self):
        ctx = self._make_context()
        state = create_initial_state(ctx)

        assert state["metrics_analysis"] == {}
        assert state["logs_analysis"] == {}
        assert state["trace_analysis"] == {}
        assert state["deployment_analysis"] == {}
        assert state["k8s_analysis"] == {}

    def test_initial_state_has_empty_collections(self):
        ctx = self._make_context()
        state = create_initial_state(ctx)

        assert state["hypotheses"] == []
        assert state["validated_hypotheses"] == []
        assert state["errors"] == []
        assert state["notifications_sent"] == []

    def test_initial_state_approved_is_none(self):
        ctx = self._make_context()
        state = create_initial_state(ctx)
        assert state["approved"] is None
        assert state["approved_by"] is None

    def test_initial_state_incident_id_is_set(self):
        ctx = self._make_context()
        state = create_initial_state(ctx)
        # incident_id should be a valid UUID string
        assert state["incident_id"]
        parsed = uuid.UUID(state["incident_id"])
        assert isinstance(parsed, uuid.UUID)

    def test_initial_state_confidence_score_is_zero(self):
        ctx = self._make_context()
        state = create_initial_state(ctx)
        assert state["confidence_score"] == 0.0

    def test_state_is_typeddict_compatible(self):
        ctx = self._make_context()
        state = create_initial_state(ctx)

        # WorkflowState is a TypedDict — ensure all expected keys are present
        expected_keys = {
            "incident_id", "correlation_id", "incident_context", "status",
            "severity", "service", "collected_events", "historical_incidents",
            "similar_runbooks", "metrics_analysis", "logs_analysis",
            "trace_analysis", "deployment_analysis", "k8s_analysis",
            "hypotheses", "validated_hypotheses", "confidence_score",
            "rca", "remediation_plan", "requires_human_approval",
            "approved", "approved_by", "notifications_sent", "errors",
            "step_timings", "created_at", "updated_at",
        }
        for key in expected_keys:
            assert key in state, f"Missing key in WorkflowState: {key}"

    def test_step_timings_starts_empty(self):
        ctx = self._make_context()
        state = create_initial_state(ctx)
        assert state["step_timings"] == {}

    def test_incident_context_is_serialized_dict(self):
        ctx = self._make_context()
        state = create_initial_state(ctx)
        # incident_context must be JSON-serializable (dict, not object)
        assert isinstance(state["incident_context"], dict)
        assert state["incident_context"]["service"] == "payment-service"
