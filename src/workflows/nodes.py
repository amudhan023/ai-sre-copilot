"""LangGraph node functions — one per workflow step."""

from __future__ import annotations

import asyncio
import json
import time
from datetime import datetime
from typing import Any

import structlog
from langchain_core.messages import HumanMessage, SystemMessage
from langchain_openai import ChatOpenAI

from src.config.settings import get_settings
from src.models.incident import IncidentContext, Severity
from src.observability.metrics import record_workflow_step
from src.storage.redis_client import get_redis_client
from src.storage.vector_store import get_vector_store
from src.workflows.state import WorkflowState

logger = structlog.get_logger(__name__)


def _now() -> str:
    return datetime.utcnow().isoformat()


def _timed(state: WorkflowState, step: str, start: float) -> dict[str, Any]:
    timings = dict(state.get("step_timings", {}))
    timings[step] = round(time.monotonic() - start, 3)
    return {"step_timings": timings, "updated_at": _now()}


# ---------------------------------------------------------------------------
# Node 1: Incident Detection
# ---------------------------------------------------------------------------


async def detect_incident_node(state: WorkflowState) -> dict[str, Any]:
    start = time.monotonic()
    log = logger.bind(step="detect_incident", incident_id=state.get("incident_id"))
    try:
        context = IncidentContext.model_validate(state["incident_context"])
        log.info("node.detect_incident", service=context.service, severity=context.severity)
        record_workflow_step("detect_incident", "success")
        return {
            "status": "investigating",
            **_timed(state, "detect_incident", start),
        }
    except Exception as exc:
        log.error("node.detect_incident.failed", error=str(exc))
        errors = list(state.get("errors", [])) + [f"detect_incident: {exc}"]
        record_workflow_step("detect_incident", "error")
        return {"errors": errors, **_timed(state, "detect_incident", start)}


# ---------------------------------------------------------------------------
# Node 2: Collect Context
# ---------------------------------------------------------------------------


async def collect_context_node(state: WorkflowState) -> dict[str, Any]:
    start = time.monotonic()
    log = logger.bind(step="collect_context", incident_id=state.get("incident_id"))
    try:
        redis = get_redis_client()
        cache_key = f"events:{state.get('correlation_id', '')}"
        cached = await redis.get_json(cache_key)

        context_events: list[dict[str, Any]] = cached or []
        context_dict = state.get("incident_context", {})
        context_events.extend(context_dict.get("events", []))

        log.info("node.collect_context", event_count=len(context_events))
        record_workflow_step("collect_context", "success")
        return {
            "collected_events": context_events,
            "status": "collecting",
            **_timed(state, "collect_context", start),
        }
    except Exception as exc:
        log.error("node.collect_context.failed", error=str(exc))
        errors = list(state.get("errors", [])) + [f"collect_context: {exc}"]
        record_workflow_step("collect_context", "error")
        return {"errors": errors, **_timed(state, "collect_context", start)}


# ---------------------------------------------------------------------------
# Node 3: Retrieve Historical Incidents
# ---------------------------------------------------------------------------


async def retrieve_historical_node(state: WorkflowState) -> dict[str, Any]:
    start = time.monotonic()
    log = logger.bind(step="retrieve_historical", incident_id=state.get("incident_id"))
    try:
        vector_store = get_vector_store()
        query = f"service:{state.get('service', '')} severity:{state.get('severity', '')} incident"
        docs = await vector_store.similarity_search(query, k=5)
        historical = [
            {"content": d.page_content[:500], "metadata": d.metadata} for d in docs
        ]
        log.info("node.retrieve_historical", count=len(historical))
        record_workflow_step("retrieve_historical", "success")
        return {
            "historical_incidents": historical,
            **_timed(state, "retrieve_historical", start),
        }
    except Exception as exc:
        log.warning("node.retrieve_historical.failed", error=str(exc))
        errors = list(state.get("errors", [])) + [f"retrieve_historical: {exc}"]
        record_workflow_step("retrieve_historical", "error")
        return {"historical_incidents": [], "errors": errors, **_timed(state, "retrieve_historical", start)}


# ---------------------------------------------------------------------------
# Node 4-8: Specialist agent nodes (lazy import to avoid circular deps)
# ---------------------------------------------------------------------------


async def _run_agent_node(
    agent_attr: str,
    state_key: str,
    state: WorkflowState,
) -> dict[str, Any]:
    start = time.monotonic()
    log = logger.bind(step=state_key, incident_id=state.get("incident_id"))
    try:
        from src.agents.factory import get_agent  # type: ignore[import]

        agent = get_agent(agent_attr)
        context = IncidentContext.model_validate(state["incident_context"])
        result = await agent.safe_analyze(context, dict(state))
        log.info(f"node.{state_key}.complete", confidence=result.confidence)
        record_workflow_step(state_key, "success")
        return {
            state_key: {
                "findings": result.findings,
                "confidence": result.confidence,
                "tokens_used": result.tokens_used,
                "error": result.error,
            },
            **_timed(state, state_key, start),
        }
    except Exception as exc:
        log.error(f"node.{state_key}.failed", error=str(exc))
        errors = list(state.get("errors", [])) + [f"{state_key}: {exc}"]
        record_workflow_step(state_key, "error")
        return {state_key: {"error": str(exc), "findings": {}}, "errors": errors, **_timed(state, state_key, start)}


async def analyze_metrics_node(state: WorkflowState) -> dict[str, Any]:
    return await _run_agent_node("metrics_agent", "metrics_analysis", state)


async def analyze_logs_node(state: WorkflowState) -> dict[str, Any]:
    return await _run_agent_node("logs_agent", "logs_analysis", state)


async def analyze_traces_node(state: WorkflowState) -> dict[str, Any]:
    return await _run_agent_node("trace_agent", "trace_analysis", state)


async def analyze_deployment_node(state: WorkflowState) -> dict[str, Any]:
    return await _run_agent_node("deployment_agent", "deployment_analysis", state)


async def analyze_k8s_node(state: WorkflowState) -> dict[str, Any]:
    return await _run_agent_node("kubernetes_agent", "k8s_analysis", state)


# ---------------------------------------------------------------------------
# Node 9: Generate Hypotheses
# ---------------------------------------------------------------------------

_HYPOTHESIS_PROMPT = """You are an SRE reasoning about the most likely root causes of an incident.

Given the analysis from all specialist agents, generate 3-5 hypotheses about what caused
the incident. For each hypothesis include supporting evidence and a preliminary confidence.

Respond ONLY with JSON:
{"hypotheses": [{"id": str, "description": str, "supporting_evidence": [str], "confidence": float}]}
"""


async def generate_hypotheses_node(state: WorkflowState) -> dict[str, Any]:
    start = time.monotonic()
    log = logger.bind(step="generate_hypotheses", incident_id=state.get("incident_id"))
    try:
        settings = get_settings()
        llm = ChatOpenAI(
            model=settings.openai.model,
            api_key=settings.openai.api_key,
            temperature=settings.openai.temperature,
        )
        evidence = {
            "metrics": state.get("metrics_analysis", {}),
            "logs": state.get("logs_analysis", {}),
            "traces": state.get("trace_analysis", {}),
            "deployments": state.get("deployment_analysis", {}),
            "kubernetes": state.get("k8s_analysis", {}),
        }
        messages = [
            SystemMessage(content=_HYPOTHESIS_PROMPT),
            HumanMessage(content=f"Evidence:\n{json.dumps(evidence, default=str)}"),
        ]
        response = await llm.ainvoke(messages)
        raw = json.loads(response.content)
        hypotheses = raw.get("hypotheses", [])
        log.info("node.generate_hypotheses", count=len(hypotheses))
        record_workflow_step("generate_hypotheses", "success")
        return {"hypotheses": hypotheses, **_timed(state, "generate_hypotheses", start)}
    except Exception as exc:
        log.error("node.generate_hypotheses.failed", error=str(exc))
        errors = list(state.get("errors", [])) + [f"generate_hypotheses: {exc}"]
        record_workflow_step("generate_hypotheses", "error")
        return {"hypotheses": [], "errors": errors, **_timed(state, "generate_hypotheses", start)}


# ---------------------------------------------------------------------------
# Node 10: Validate Hypotheses
# ---------------------------------------------------------------------------

_VALIDATION_PROMPT = """Validate each hypothesis against the available evidence.

For each hypothesis, determine:
1. Whether the evidence strongly supports or contradicts it
2. Add any contradicting evidence found
3. Update confidence based on validation

Respond ONLY with JSON:
{"validated_hypotheses": [{"id": str, "description": str, "supporting_evidence": [str],
"contradicting_evidence": [str], "confidence": float, "verdict": "supported"|"refuted"|"uncertain"}]}
"""


async def validate_hypotheses_node(state: WorkflowState) -> dict[str, Any]:
    start = time.monotonic()
    log = logger.bind(step="validate_hypotheses")
    try:
        hypotheses = state.get("hypotheses", [])
        if not hypotheses:
            return {"validated_hypotheses": [], **_timed(state, "validate_hypotheses", start)}

        settings = get_settings()
        llm = ChatOpenAI(
            model=settings.openai.model,
            api_key=settings.openai.api_key,
            temperature=0.0,
        )
        combined = {
            "hypotheses": hypotheses,
            "all_evidence": {
                "metrics": state.get("metrics_analysis", {}),
                "logs": state.get("logs_analysis", {}),
                "traces": state.get("trace_analysis", {}),
                "deployments": state.get("deployment_analysis", {}),
                "k8s": state.get("k8s_analysis", {}),
            },
        }
        messages = [
            SystemMessage(content=_VALIDATION_PROMPT),
            HumanMessage(content=json.dumps(combined, default=str)),
        ]
        response = await llm.ainvoke(messages)
        raw = json.loads(response.content)
        validated = raw.get("validated_hypotheses", hypotheses)
        log.info("node.validate_hypotheses", count=len(validated))
        record_workflow_step("validate_hypotheses", "success")
        return {"validated_hypotheses": validated, **_timed(state, "validate_hypotheses", start)}
    except Exception as exc:
        log.error("node.validate_hypotheses.failed", error=str(exc))
        errors = list(state.get("errors", [])) + [f"validate_hypotheses: {exc}"]
        return {
            "validated_hypotheses": state.get("hypotheses", []),
            "errors": errors,
            **_timed(state, "validate_hypotheses", start),
        }


# ---------------------------------------------------------------------------
# Node 11: Score Confidence
# ---------------------------------------------------------------------------


async def score_confidence_node(state: WorkflowState) -> dict[str, Any]:
    start = time.monotonic()
    validated = state.get("validated_hypotheses", [])
    agent_confidences = [
        state.get(k, {}).get("confidence", 0.0)
        for k in ["metrics_analysis", "logs_analysis", "trace_analysis",
                   "deployment_analysis", "k8s_analysis"]
    ]
    hypothesis_score = (
        max((h.get("confidence", 0.0) for h in validated), default=0.0)
        if validated else 0.0
    )
    agent_avg = sum(agent_confidences) / len(agent_confidences) if agent_confidences else 0.0
    confidence = round(0.4 * hypothesis_score + 0.6 * agent_avg, 3)

    record_workflow_step("score_confidence", "success")
    return {"confidence_score": confidence, **_timed(state, "score_confidence", start)}


# ---------------------------------------------------------------------------
# Node 12: Generate RCA
# ---------------------------------------------------------------------------


async def generate_rca_node(state: WorkflowState) -> dict[str, Any]:
    start = time.monotonic()
    log = logger.bind(step="generate_rca")
    try:
        from src.agents.factory import get_agent  # type: ignore[import]

        agent = get_agent("rca_agent")
        context = IncidentContext.model_validate(state["incident_context"])
        result = await agent.safe_analyze(context, dict(state))
        rca_markdown = result.findings.get("rca_markdown", "")
        log.info("node.generate_rca.complete", confidence=result.confidence)
        record_workflow_step("generate_rca", "success")
        return {
            "rca": rca_markdown,
            "rca_analysis": result.findings,
            **_timed(state, "generate_rca", start),
        }
    except Exception as exc:
        log.error("node.generate_rca.failed", error=str(exc))
        errors = list(state.get("errors", [])) + [f"generate_rca: {exc}"]
        record_workflow_step("generate_rca", "error")
        return {"rca": "", "errors": errors, **_timed(state, "generate_rca", start)}


# ---------------------------------------------------------------------------
# Node 13: Generate Remediation
# ---------------------------------------------------------------------------

_REMEDIATION_PROMPT = """Based on the RCA and evidence, generate a concrete remediation plan.

Respond ONLY with JSON:
{
  "steps": [
    {
      "order": int,
      "action": str,
      "command": str | null,
      "is_automated": bool,
      "risk_level": "critical"|"high"|"medium"|"low"|"info",
      "estimated_duration_seconds": int,
      "rollback_command": str | null
    }
  ],
  "requires_approval": bool,
  "notes": str
}
"""


async def generate_remediation_node(state: WorkflowState) -> dict[str, Any]:
    start = time.monotonic()
    log = logger.bind(step="generate_remediation")
    try:
        settings = get_settings()
        llm = ChatOpenAI(
            model=settings.openai.model,
            api_key=settings.openai.api_key,
            temperature=0.1,
        )
        combined = {
            "rca": state.get("rca", ""),
            "rca_analysis": state.get("rca_analysis", {}),
            "deployment_analysis": state.get("deployment_analysis", {}),
            "k8s_analysis": state.get("k8s_analysis", {}),
            "runbook_steps": state.get("runbook_analysis", {}).get("findings", {}).get("recommended_steps", []),
            "severity": state.get("severity", "medium"),
        }
        messages = [
            SystemMessage(content=_REMEDIATION_PROMPT),
            HumanMessage(content=json.dumps(combined, default=str)),
        ]
        response = await llm.ainvoke(messages)
        plan = json.loads(response.content)
        severity = state.get("severity", "medium")
        plan["requires_approval"] = plan.get(
            "requires_approval", severity in (Severity.CRITICAL, Severity.HIGH)
        )
        log.info("node.generate_remediation.complete", steps=len(plan.get("steps", [])))
        record_workflow_step("generate_remediation", "success")
        return {
            "remediation_plan": plan,
            "requires_human_approval": plan.get("requires_approval", True),
            **_timed(state, "generate_remediation", start),
        }
    except Exception as exc:
        log.error("node.generate_remediation.failed", error=str(exc))
        errors = list(state.get("errors", [])) + [f"generate_remediation: {exc}"]
        record_workflow_step("generate_remediation", "error")
        return {
            "remediation_plan": {"steps": [], "requires_approval": True},
            "errors": errors,
            **_timed(state, "generate_remediation", start),
        }


# ---------------------------------------------------------------------------
# Node 14: Human Approval
# ---------------------------------------------------------------------------


async def human_approval_node(state: WorkflowState) -> dict[str, Any]:
    start = time.monotonic()
    log = logger.bind(step="human_approval", incident_id=state.get("incident_id"))

    if not state.get("requires_human_approval", True):
        log.info("node.human_approval.skipped")
        return {"approved": True, **_timed(state, "human_approval", start)}

    settings = get_settings()
    timeout = settings.workflow.hitl_approval_timeout
    redis = get_redis_client()
    channel = f"approval:{state.get('incident_id', 'unknown')}"

    log.info("node.human_approval.waiting", channel=channel, timeout=timeout)
    await redis.set_json(
        f"pending_approval:{state.get('incident_id')}",
        {
            "incident_id": state.get("incident_id"),
            "rca": state.get("rca", "")[:500],
            "remediation_steps": state.get("remediation_plan", {}).get("steps", []),
            "channel": channel,
        },
        ttl=timeout + 60,
    )

    pubsub = redis.subscribe()
    await pubsub.subscribe(channel)

    try:
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            msg = await asyncio.wait_for(pubsub.get_message(ignore_subscribe_messages=True), timeout=5.0)
            if msg and msg.get("type") == "message":
                data = json.loads(msg["data"])
                approved = data.get("approved", False)
                approver = data.get("approved_by", "unknown")
                log.info("node.human_approval.received", approved=approved, approver=approver)
                record_workflow_step("human_approval", "approved" if approved else "rejected")
                return {
                    "approved": approved,
                    "approved_by": approver,
                    "status": "approved" if approved else "rejected",
                    **_timed(state, "human_approval", start),
                }
    except asyncio.TimeoutError:
        pass
    except Exception as exc:
        log.warning("node.human_approval.error", error=str(exc))
    finally:
        await pubsub.unsubscribe(channel)

    log.warning("node.human_approval.timed_out", timeout=timeout)
    record_workflow_step("human_approval", "timeout")
    return {
        "approved": False,
        "approved_by": None,
        "status": "approval_timeout",
        **_timed(state, "human_approval", start),
    }


# ---------------------------------------------------------------------------
# Node 15: Notify
# ---------------------------------------------------------------------------


async def notify_node(state: WorkflowState) -> dict[str, Any]:
    start = time.monotonic()
    log = logger.bind(step="notify", incident_id=state.get("incident_id"))
    notifications: list[str] = []

    settings = get_settings()

    try:
        if settings.slack.enabled and settings.slack.bot_token:
            await _send_slack_notification(state, settings)
            notifications.append("slack")
            log.info("node.notify.slack_sent")
    except Exception as exc:
        log.warning("node.notify.slack_failed", error=str(exc))

    try:
        if settings.jira.enabled and settings.jira.api_token:
            await _create_jira_ticket(state, settings)
            notifications.append("jira")
            log.info("node.notify.jira_created")
    except Exception as exc:
        log.warning("node.notify.jira_failed", error=str(exc))

    record_workflow_step("notify", "success")
    return {
        "notifications_sent": notifications,
        "status": "resolved" if state.get("approved") else "pending_remediation",
        **_timed(state, "notify", start),
    }


async def _send_slack_notification(state: WorkflowState, settings: Any) -> None:
    import httpx

    rca_excerpt = (state.get("rca") or "")[:500]
    text = (
        f":rotating_light: *Incident Alert* — `{state.get('service')}` "
        f"[{state.get('severity', '').upper()}]\n"
        f"*Confidence:* {state.get('confidence_score', 0):.0%}\n"
        f"*RCA Summary:*\n{rca_excerpt}"
    )
    async with httpx.AsyncClient() as client:
        await client.post(
            "https://slack.com/api/chat.postMessage",
            headers={"Authorization": f"Bearer {settings.slack.bot_token}"},
            json={"channel": settings.slack.channel_incidents, "text": text},
            timeout=10.0,
        )


async def _create_jira_ticket(state: WorkflowState, settings: Any) -> None:
    import httpx
    from httpx import BasicAuth

    payload = {
        "fields": {
            "project": {"key": settings.jira.project_key},
            "summary": f"[AI-SRE] Incident: {state.get('service')} — {state.get('severity', '').upper()}",
            "description": state.get("rca", "")[:2000],
            "issuetype": {"name": "Incident"},
            "priority": {"name": "High" if state.get("severity") in ("critical", "high") else "Medium"},
        }
    }
    async with httpx.AsyncClient() as client:
        await client.post(
            f"{settings.jira.url}/rest/api/3/issue",
            auth=BasicAuth(settings.jira.email, settings.jira.api_token),
            json=payload,
            timeout=10.0,
        )


# ---------------------------------------------------------------------------
# Conditional edge router
# ---------------------------------------------------------------------------


def route_after_scoring(state: WorkflowState) -> str:
    confidence = state.get("confidence_score", 0.0)
    if confidence < 0.5:
        logger.info("routing.low_confidence", confidence=confidence, route="human_approval")
        return "human_approval"
    logger.info("routing.high_confidence", confidence=confidence, route="generate_rca")
    return "generate_rca"
