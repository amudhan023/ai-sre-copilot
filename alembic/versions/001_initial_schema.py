"""Initial database schema — incidents, raw_events, analyses tables.

Revision ID: 001
Revises:
Create Date: 2025-01-01 00:00:00.000000
"""

from __future__ import annotations

from alembic import op
import sqlalchemy as sa
from sqlalchemy.dialects import postgresql

revision = "001"
down_revision = None
branch_labels = None
depends_on = None


def upgrade() -> None:
    # ------------------------------------------------------------------
    # Custom enum types
    # ------------------------------------------------------------------
    severity_enum = postgresql.ENUM(
        "critical", "high", "medium", "low", "info",
        name="severity_enum",
        create_type=True,
    )
    incident_status_enum = postgresql.ENUM(
        "open", "investigating", "analyzing", "pending_approval",
        "remediating", "resolved", "closed",
        name="incident_status_enum",
        create_type=True,
    )
    event_type_enum = postgresql.ENUM(
        "alert", "log", "metric", "trace", "deployment", "k8s_event",
        name="event_type_enum",
        create_type=True,
    )

    severity_enum.create(op.get_bind(), checkfirst=True)
    incident_status_enum.create(op.get_bind(), checkfirst=True)
    event_type_enum.create(op.get_bind(), checkfirst=True)

    # ------------------------------------------------------------------
    # incidents table
    # ------------------------------------------------------------------
    op.create_table(
        "incidents",
        sa.Column("id", postgresql.UUID(as_uuid=True), primary_key=True),
        sa.Column("title", sa.String(512), nullable=False),
        sa.Column("description", sa.Text, nullable=True),
        sa.Column("severity", sa.Enum("critical", "high", "medium", "low", "info", name="severity_enum"), nullable=False, server_default="medium"),
        sa.Column("status", sa.Enum("open", "investigating", "analyzing", "pending_approval", "remediating", "resolved", "closed", name="incident_status_enum"), nullable=False, server_default="open"),
        sa.Column("service", sa.String(256), nullable=False),
        sa.Column("environment", sa.String(64), nullable=False, server_default="production"),
        sa.Column("correlation_id", sa.String(256), nullable=True),
        sa.Column("raw_events", postgresql.JSON, nullable=False, server_default="{}"),
        sa.Column("enriched_context", postgresql.JSON, nullable=True, server_default="{}"),
        sa.Column("rca", sa.Text, nullable=True),
        sa.Column("remediation_plan", postgresql.JSON, nullable=True, server_default="{}"),
        sa.Column("confidence_score", sa.Float, nullable=True),
        sa.Column("workflow_state", postgresql.JSON, nullable=True, server_default="{}"),
        sa.Column("jira_issue_key", sa.String(64), nullable=True),
        sa.Column("slack_thread_ts", sa.String(64), nullable=True),
        sa.Column("detected_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("resolved_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.func.now()),
        sa.Column("updated_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.func.now(), onupdate=sa.func.now()),
    )

    # Indexes for common query patterns
    op.create_index("ix_incidents_service", "incidents", ["service"])
    op.create_index("ix_incidents_status", "incidents", ["status"])
    op.create_index("ix_incidents_severity", "incidents", ["severity"])
    op.create_index("ix_incidents_detected_at", "incidents", ["detected_at"])
    op.create_index("ix_incidents_correlation_id", "incidents", ["correlation_id"])
    op.create_index(
        "ix_incidents_service_status",
        "incidents",
        ["service", "status"],
    )

    # ------------------------------------------------------------------
    # raw_events table
    # ------------------------------------------------------------------
    op.create_table(
        "raw_events",
        sa.Column("id", postgresql.UUID(as_uuid=True), primary_key=True),
        sa.Column("incident_id", postgresql.UUID(as_uuid=True), sa.ForeignKey("incidents.id", ondelete="SET NULL"), nullable=True),
        sa.Column("event_type", sa.Enum("alert", "log", "metric", "trace", "deployment", "k8s_event", name="event_type_enum"), nullable=False),
        sa.Column("source", sa.String(256), nullable=False),
        sa.Column("service", sa.String(256), nullable=False),
        sa.Column("payload", postgresql.JSON, nullable=False),
        sa.Column("kafka_topic", sa.String(256), nullable=True),
        sa.Column("kafka_offset", sa.BigInteger, nullable=True),
        sa.Column("event_time", sa.DateTime(timezone=True), nullable=False),
        sa.Column("ingested_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.func.now()),
    )

    op.create_index("ix_raw_events_incident_id", "raw_events", ["incident_id"])
    op.create_index("ix_raw_events_service", "raw_events", ["service"])
    op.create_index("ix_raw_events_event_type", "raw_events", ["event_type"])
    op.create_index("ix_raw_events_event_time", "raw_events", ["event_time"])

    # ------------------------------------------------------------------
    # analyses table
    # ------------------------------------------------------------------
    op.create_table(
        "analyses",
        sa.Column("id", postgresql.UUID(as_uuid=True), primary_key=True),
        sa.Column("incident_id", postgresql.UUID(as_uuid=True), sa.ForeignKey("incidents.id", ondelete="CASCADE"), nullable=False),
        sa.Column("agent_name", sa.String(128), nullable=False),
        sa.Column("analysis_type", sa.String(128), nullable=False),
        sa.Column("findings", postgresql.JSON, nullable=False),
        sa.Column("confidence", sa.Float, nullable=True),
        sa.Column("tokens_used", sa.Integer, nullable=True),
        sa.Column("latency_ms", sa.Integer, nullable=True),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.func.now()),
    )

    op.create_index("ix_analyses_incident_id", "analyses", ["incident_id"])
    op.create_index("ix_analyses_agent_name", "analyses", ["agent_name"])


def downgrade() -> None:
    op.drop_table("analyses")
    op.drop_table("raw_events")
    op.drop_table("incidents")

    op.execute("DROP TYPE IF EXISTS event_type_enum")
    op.execute("DROP TYPE IF EXISTS incident_status_enum")
    op.execute("DROP TYPE IF EXISTS severity_enum")
