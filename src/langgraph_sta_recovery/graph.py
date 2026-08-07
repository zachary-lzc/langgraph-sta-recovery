"""StateGraph assembly for the resumable STA recovery workflow."""

from functools import partial
from typing import Any

from langgraph.checkpoint.memory import MemorySaver
from langgraph.graph import END, START, StateGraph
from langgraph.types import RetryPolicy

from langgraph_sta_recovery.nodes.approval import (
    request_approval,
    request_manual_intervention,
)
from langgraph_sta_recovery.nodes.intake import (
    check_business_eligibility,
    collect_repair_evidence,
    normalize_request,
    resolve_sta_context,
    route_eligibility,
    route_request,
    validate_request,
)
from langgraph_sta_recovery.nodes.planning import (
    build_removal_plan_node,
    build_sql_preview_node,
    explain_repair_plan,
    route_plan_validation,
    validate_repair_plan,
)
from langgraph_sta_recovery.nodes.recovery import (
    check_delivery_progress,
    check_new_fba_matching,
    check_upload_progress,
    evaluate_delivery_recovery,
    evaluate_upload_recovery,
    trigger_delivery_recovery,
    trigger_upload_recovery,
    wait_for_delivery,
    wait_for_upload,
)
from langgraph_sta_recovery.nodes.repair import (
    execute_repair_transaction,
    refresh_and_compare_snapshot,
    verify_repair_result,
)
from langgraph_sta_recovery.nodes.terminal import cancel_recovery, complete_recovery
from langgraph_sta_recovery.services import RecoveryServices
from langgraph_sta_recovery.state import StaRecoveryState


def build_graph(
    *,
    services: RecoveryServices,
    checkpointer: Any | None = None,
    max_recovery_attempts: int = 3,
):
    """Compile the production-shaped graph with injectable integration boundaries."""

    workflow = StateGraph(StaRecoveryState)
    technical_retry = RetryPolicy(
        initial_interval=0.1,
        max_attempts=3,
        jitter=False,
        retry_on=ConnectionError,
    )

    workflow.add_node("normalize_request", normalize_request)
    workflow.add_node("validate_request", validate_request)
    workflow.add_node(
        "resolve_sta_context",
        partial(resolve_sta_context, services=services),
        retry_policy=technical_retry,
    )
    workflow.add_node(
        "collect_repair_evidence",
        partial(collect_repair_evidence, services=services),
        retry_policy=technical_retry,
    )
    workflow.add_node("check_business_eligibility", check_business_eligibility)
    workflow.add_node("build_removal_plan", build_removal_plan_node)
    workflow.add_node("build_sql_preview", build_sql_preview_node)
    workflow.add_node(
        "explain_repair_plan",
        partial(explain_repair_plan, services=services),
        retry_policy=technical_retry,
    )
    workflow.add_node("validate_repair_plan", validate_repair_plan)
    workflow.add_node("request_approval", request_approval)
    workflow.add_node("request_manual_intervention", request_manual_intervention)
    workflow.add_node(
        "refresh_and_compare_snapshot",
        partial(refresh_and_compare_snapshot, services=services),
    )
    workflow.add_node(
        "execute_repair_transaction",
        partial(execute_repair_transaction, services=services),
    )
    workflow.add_node(
        "verify_repair_result",
        partial(verify_repair_result, services=services),
    )
    workflow.add_node(
        "trigger_upload_recovery",
        partial(trigger_upload_recovery, services=services),
    )
    workflow.add_node("wait_for_upload", wait_for_upload)
    workflow.add_node(
        "check_upload_progress",
        partial(check_upload_progress, services=services),
        retry_policy=technical_retry,
    )
    workflow.add_node(
        "check_new_fba_matching",
        partial(check_new_fba_matching, services=services),
        retry_policy=technical_retry,
    )
    workflow.add_node(
        "evaluate_upload_recovery",
        partial(evaluate_upload_recovery, max_recovery_attempts=max_recovery_attempts),
    )
    workflow.add_node(
        "trigger_delivery_recovery",
        partial(trigger_delivery_recovery, services=services),
    )
    workflow.add_node("wait_for_delivery", wait_for_delivery)
    workflow.add_node(
        "check_delivery_progress",
        partial(check_delivery_progress, services=services),
        retry_policy=technical_retry,
    )
    workflow.add_node(
        "evaluate_delivery_recovery",
        partial(evaluate_delivery_recovery, max_recovery_attempts=max_recovery_attempts),
    )
    workflow.add_node("complete_recovery", complete_recovery)
    workflow.add_node("cancel_recovery", cancel_recovery)

    workflow.add_edge(START, "normalize_request")
    workflow.add_edge("normalize_request", "validate_request")
    workflow.add_conditional_edges("validate_request", route_request)
    workflow.add_conditional_edges("check_business_eligibility", route_eligibility)
    workflow.add_edge("build_removal_plan", "build_sql_preview")
    workflow.add_edge("explain_repair_plan", "validate_repair_plan")
    workflow.add_conditional_edges("validate_repair_plan", route_plan_validation)
    workflow.add_edge("execute_repair_transaction", "verify_repair_result")
    workflow.add_edge("trigger_upload_recovery", "wait_for_upload")
    workflow.add_edge("check_new_fba_matching", "evaluate_upload_recovery")
    workflow.add_edge("trigger_delivery_recovery", "wait_for_delivery")
    workflow.add_edge("check_delivery_progress", "evaluate_delivery_recovery")
    workflow.add_edge("complete_recovery", END)
    workflow.add_edge("cancel_recovery", END)

    return workflow.compile(checkpointer=checkpointer or MemorySaver())
