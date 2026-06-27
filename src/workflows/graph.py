"""LangGraph StateGraph definition with checkpointing for fault tolerance."""

from __future__ import annotations

from functools import lru_cache

from langgraph.checkpoint.memory import MemorySaver
from langgraph.graph import END, START, StateGraph

from src.workflows.nodes import (
    analyze_deployment_node,
    analyze_k8s_node,
    analyze_logs_node,
    analyze_metrics_node,
    analyze_traces_node,
    collect_context_node,
    detect_incident_node,
    generate_hypotheses_node,
    generate_rca_node,
    generate_remediation_node,
    human_approval_node,
    notify_node,
    retrieve_historical_node,
    route_after_scoring,
    score_confidence_node,
    validate_hypotheses_node,
)
from src.workflows.state import WorkflowState


def build_workflow_graph() -> StateGraph:
    """Construct the full LangGraph incident response workflow."""
    graph = StateGraph(WorkflowState)

    # Register all nodes
    graph.add_node("detect_incident", detect_incident_node)
    graph.add_node("collect_context", collect_context_node)
    graph.add_node("retrieve_historical", retrieve_historical_node)
    graph.add_node("analyze_metrics", analyze_metrics_node)
    graph.add_node("analyze_logs", analyze_logs_node)
    graph.add_node("analyze_traces", analyze_traces_node)
    graph.add_node("analyze_deployment", analyze_deployment_node)
    graph.add_node("analyze_k8s", analyze_k8s_node)
    graph.add_node("generate_hypotheses", generate_hypotheses_node)
    graph.add_node("validate_hypotheses", validate_hypotheses_node)
    graph.add_node("score_confidence", score_confidence_node)
    graph.add_node("generate_rca", generate_rca_node)
    graph.add_node("generate_remediation", generate_remediation_node)
    graph.add_node("human_approval", human_approval_node)
    graph.add_node("notify", notify_node)

    # Linear entry sequence
    graph.add_edge(START, "detect_incident")
    graph.add_edge("detect_incident", "collect_context")
    graph.add_edge("collect_context", "retrieve_historical")

    # Fan-out: parallel analysis after context collection
    for analysis_node in [
        "analyze_metrics",
        "analyze_logs",
        "analyze_traces",
        "analyze_deployment",
        "analyze_k8s",
    ]:
        graph.add_edge("retrieve_historical", analysis_node)
        graph.add_edge(analysis_node, "generate_hypotheses")

    # Reasoning chain
    graph.add_edge("generate_hypotheses", "validate_hypotheses")
    graph.add_edge("validate_hypotheses", "score_confidence")

    # Conditional routing based on confidence
    graph.add_conditional_edges(
        "score_confidence",
        route_after_scoring,
        {
            "generate_rca": "generate_rca",
            "human_approval": "human_approval",
        },
    )

    # Low-confidence path: human reviews before RCA
    graph.add_edge("human_approval", "generate_rca")

    # Final linear sequence
    graph.add_edge("generate_rca", "generate_remediation")
    graph.add_edge("generate_remediation", "notify")
    graph.add_edge("notify", END)

    return graph


@lru_cache(maxsize=1)
def get_workflow():  # type: ignore[return]
    """Return the compiled workflow graph singleton with in-memory checkpointing."""
    checkpointer = MemorySaver()
    graph = build_workflow_graph()
    return graph.compile(checkpointer=checkpointer)
