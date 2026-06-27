"""LangGraph workflow state definition and initial state factory."""

from __future__ import annotations

from datetime import datetime
from typing import Any, TypedDict

from src.models.incident import IncidentContext


class WorkflowState(TypedDict, total=False):
    # Identity
    incident_id: str
    correlation_id: str
    incident_context: dict[str, Any]
    # Status
    status: str
    severity: str
    service: str
    # Collected data
    collected_events: list[dict[str, Any]]
    historical_incidents: list[dict[str, Any]]
    similar_runbooks: list[dict[str, Any]]
    # Agent analysis outputs
    metrics_analysis: dict[str, Any]
    logs_analysis: dict[str, Any]
    trace_analysis: dict[str, Any]
    deployment_analysis: dict[str, Any]
    k8s_analysis: dict[str, Any]
    runbook_analysis: dict[str, Any]
    # Reasoning
    hypotheses: list[dict[str, Any]]
    validated_hypotheses: list[dict[str, Any]]
    confidence_score: float
    # Outputs
    rca: str
    remediation_plan: dict[str, Any]
    # Human-in-the-loop
    requires_human_approval: bool
    approved: bool | None
    approved_by: str | None
    # Notifications
    notifications_sent: list[str]
    # Diagnostics
    errors: list[str]
    step_timings: dict[str, float]
    created_at: str
    updated_at: str


def create_initial_state(context: IncidentContext) -> WorkflowState:
    """Factory that builds a zeroed WorkflowState from an IncidentContext."""
    now = datetime.utcnow().isoformat()
    return WorkflowState(
        incident_id=context.correlation_id,
        correlation_id=context.correlation_id,
        incident_context=context.model_dump(mode="json"),
        status="open",
        severity=context.severity,
        service=context.service,
        collected_events=[],
        historical_incidents=[],
        similar_runbooks=[],
        metrics_analysis={},
        logs_analysis={},
        trace_analysis={},
        deployment_analysis={},
        k8s_analysis={},
        runbook_analysis={},
        hypotheses=[],
        validated_hypotheses=[],
        confidence_score=0.0,
        rca="",
        remediation_plan={},
        requires_human_approval=True,
        approved=None,
        approved_by=None,
        notifications_sent=[],
        errors=[],
        step_timings={},
        created_at=now,
        updated_at=now,
    )
