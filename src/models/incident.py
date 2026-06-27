"""Core domain models for incidents, alerts, and analysis artifacts."""

from __future__ import annotations

import uuid
from datetime import datetime
from enum import StrEnum
from typing import Any

from pydantic import BaseModel, Field, model_validator
from sqlalchemy import JSON, DateTime, Enum, ForeignKey, String, Text
from sqlalchemy.dialects.postgresql import UUID
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column, relationship


# ---------------------------------------------------------------------------
# Enumerations
# ---------------------------------------------------------------------------


class Severity(StrEnum):
    CRITICAL = "critical"
    HIGH = "high"
    MEDIUM = "medium"
    LOW = "low"
    INFO = "info"


class IncidentStatus(StrEnum):
    OPEN = "open"
    INVESTIGATING = "investigating"
    ANALYZING = "analyzing"
    PENDING_APPROVAL = "pending_approval"
    REMEDIATING = "remediating"
    RESOLVED = "resolved"
    CLOSED = "closed"


class EventType(StrEnum):
    ALERT = "alert"
    LOG = "log"
    METRIC = "metric"
    TRACE = "trace"
    DEPLOYMENT = "deployment"
    K8S_EVENT = "k8s_event"


# ---------------------------------------------------------------------------
# SQLAlchemy ORM models
# ---------------------------------------------------------------------------


class Base(DeclarativeBase):
    pass


class IncidentORM(Base):
    __tablename__ = "incidents"

    id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    title: Mapped[str] = mapped_column(String(512), nullable=False)
    description: Mapped[str] = mapped_column(Text, nullable=True)
    severity: Mapped[str] = mapped_column(
        Enum(Severity, name="severity_enum"), nullable=False, default=Severity.MEDIUM
    )
    status: Mapped[str] = mapped_column(
        Enum(IncidentStatus, name="incident_status_enum"),
        nullable=False,
        default=IncidentStatus.OPEN,
    )
    service: Mapped[str] = mapped_column(String(256), nullable=False)
    environment: Mapped[str] = mapped_column(String(64), nullable=False, default="production")
    correlation_id: Mapped[str] = mapped_column(String(256), nullable=True, index=True)
    raw_events: Mapped[dict] = mapped_column(JSON, nullable=False, default=dict)
    enriched_context: Mapped[dict] = mapped_column(JSON, nullable=True, default=dict)
    rca: Mapped[str] = mapped_column(Text, nullable=True)
    remediation_plan: Mapped[dict] = mapped_column(JSON, nullable=True, default=dict)
    confidence_score: Mapped[float] = mapped_column(nullable=True)
    workflow_state: Mapped[dict] = mapped_column(JSON, nullable=True, default=dict)
    jira_issue_key: Mapped[str] = mapped_column(String(64), nullable=True)
    slack_thread_ts: Mapped[str] = mapped_column(String(64), nullable=True)
    detected_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    resolved_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=True)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, default=datetime.utcnow
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, default=datetime.utcnow, onupdate=datetime.utcnow
    )

    events: Mapped[list[RawEventORM]] = relationship("RawEventORM", back_populates="incident")
    analyses: Mapped[list[AnalysisORM]] = relationship("AnalysisORM", back_populates="incident")


class RawEventORM(Base):
    __tablename__ = "raw_events"

    id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    incident_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True), ForeignKey("incidents.id"), nullable=True, index=True
    )
    event_type: Mapped[str] = mapped_column(
        Enum(EventType, name="event_type_enum"), nullable=False
    )
    source: Mapped[str] = mapped_column(String(256), nullable=False)
    service: Mapped[str] = mapped_column(String(256), nullable=False)
    payload: Mapped[dict] = mapped_column(JSON, nullable=False)
    kafka_topic: Mapped[str] = mapped_column(String(256), nullable=True)
    kafka_offset: Mapped[int] = mapped_column(nullable=True)
    event_time: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    ingested_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, default=datetime.utcnow
    )

    incident: Mapped[IncidentORM] = relationship("IncidentORM", back_populates="events")


class AnalysisORM(Base):
    __tablename__ = "analyses"

    id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    incident_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True), ForeignKey("incidents.id"), nullable=False, index=True
    )
    agent_name: Mapped[str] = mapped_column(String(128), nullable=False)
    analysis_type: Mapped[str] = mapped_column(String(128), nullable=False)
    findings: Mapped[dict] = mapped_column(JSON, nullable=False)
    confidence: Mapped[float] = mapped_column(nullable=True)
    tokens_used: Mapped[int] = mapped_column(nullable=True)
    latency_ms: Mapped[int] = mapped_column(nullable=True)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, default=datetime.utcnow
    )

    incident: Mapped[IncidentORM] = relationship("IncidentORM", back_populates="analyses")


# ---------------------------------------------------------------------------
# Pydantic domain models (API + workflow)
# ---------------------------------------------------------------------------


class RawEvent(BaseModel):
    """A single operational event ingested from any Kafka topic."""

    id: uuid.UUID = Field(default_factory=uuid.uuid4)
    event_type: EventType
    source: str
    service: str
    environment: str = "production"
    payload: dict[str, Any]
    event_time: datetime
    kafka_topic: str | None = None
    kafka_offset: int | None = None


class IncidentContext(BaseModel):
    """Enriched context produced by Flink — consumed by LangGraph workflow."""

    correlation_id: str = Field(default_factory=lambda: str(uuid.uuid4()))
    title: str
    severity: Severity
    service: str
    environment: str = "production"
    events: list[RawEvent] = Field(default_factory=list)
    alert_count: int = 0
    error_rate: float | None = None
    latency_p99: float | None = None
    affected_services: list[str] = Field(default_factory=list)
    deployment_id: str | None = None
    window_start: datetime | None = None
    window_end: datetime | None = None
    detected_at: datetime = Field(default_factory=datetime.utcnow)
    metadata: dict[str, Any] = Field(default_factory=dict)

    @model_validator(mode="after")
    def ensure_affected_services(self) -> IncidentContext:
        if self.service not in self.affected_services:
            self.affected_services.insert(0, self.service)
        return self


class Hypothesis(BaseModel):
    """A root cause hypothesis generated by an agent."""

    id: uuid.UUID = Field(default_factory=uuid.uuid4)
    description: str
    supporting_evidence: list[str] = Field(default_factory=list)
    contradicting_evidence: list[str] = Field(default_factory=list)
    confidence: float = Field(ge=0.0, le=1.0)
    agent_source: str


class RemediationStep(BaseModel):
    """A single step in a remediation plan."""

    order: int
    action: str
    command: str | None = None
    is_automated: bool = False
    risk_level: Severity = Severity.LOW
    estimated_duration_seconds: int = 60
    rollback_command: str | None = None


class RemediationPlan(BaseModel):
    """Complete remediation plan for an incident."""

    incident_id: uuid.UUID
    steps: list[RemediationStep] = Field(default_factory=list)
    requires_approval: bool = True
    approved_by: str | None = None
    approved_at: datetime | None = None
    executed_at: datetime | None = None
    notes: str = ""


class IncidentCreate(BaseModel):
    title: str
    description: str = ""
    severity: Severity
    service: str
    environment: str = "production"
    correlation_id: str | None = None
    raw_events: dict[str, Any] = Field(default_factory=dict)


class IncidentRead(BaseModel):
    id: uuid.UUID
    title: str
    description: str | None
    severity: Severity
    status: IncidentStatus
    service: str
    environment: str
    correlation_id: str | None
    rca: str | None
    remediation_plan: dict[str, Any] | None
    confidence_score: float | None
    detected_at: datetime
    resolved_at: datetime | None
    created_at: datetime
    updated_at: datetime

    model_config = {"from_attributes": True}
