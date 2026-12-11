# worker/activities.py
import asyncio
import hashlib

from temporalio import activity
from temporalio.exceptions import ApplicationError

from shared import (
    ActionCommitInput,
    ActionCommitResult,
    ActionCompensateInput,
    ActionReservation,
    ActionReserveInput,
    DraftInput,
    DraftProposal,
    ResearchInput,
    ResearchResult,
)

# Simulated idempotency store representing a downstream service's Idempotency-Key ledger.
# In production, pass `idempotency_key` to the external API (e.g., Stripe, ERP, CRM) or persist in PostgreSQL.
_RESERVATION_LEDGER: dict[str, ActionReservation] = {}
_COMMIT_LEDGER: dict[str, ActionCommitResult] = {}


def _deterministic_token(prefix: str, key: str) -> str:
    digest = hashlib.sha256(key.encode("utf-8")).hexdigest()[:10]
    return f"{prefix}_{digest}"


@activity.defn
async def research_context(req: ResearchInput) -> ResearchResult:
    """
    Non-deterministic I/O boundary: retrieval / tool calls.
    Demonstrates activity heartbeating and Temporal's automatic retry policy on transient failures.
    """
    info = activity.info()
    activity.logger.info("Running research_context (attempt=%d)", info.attempt)

    stages = [
        "querying knowledge base",
        "checking policy constraints",
        "verifying account context",
    ]
    for idx, stage in enumerate(stages, start=1):
        activity.heartbeat({"stage": stage, "step": idx, "total": len(stages)})
        await asyncio.sleep(0.6)

        # Optionally simulate a transient upstream error (e.g., LLM/tool 429 rate limit) on attempt #1.
        # Temporal automatically retries with exponential backoff while preserving workflow state.
        if req.simulate_flaky_tool and info.attempt == 1 and idx == 2:
            activity.logger.warning("Simulating transient 429 rate-limit error on attempt #1")
            raise ApplicationError(
                "Simulated upstream tool 429 rate-limit error on attempt #1",
                type="TransientToolError",
                non_retryable=False,
            )

    sources = [
        "runbooks/approval-policy-v3.md",
        "crm/account-risk-profile.json",
        "audit/recent-change-log.parquet",
    ]
    findings = (
        f"Verified policy context for '{req.prompt[:90]}'. "
        f"Collected {len(sources)} authoritative sources; action exceeds auto-approval threshold "
        "and requires Human-in-the-Loop sign-off."
    )
    return ResearchResult(sources=sources, findings=findings, attempts_used=info.attempt)


@activity.defn
async def draft_proposal(req: DraftInput) -> DraftProposal:
    """
    Non-deterministic LLM generation step.
    Because its output is recorded in Temporal's event history, worker restarts or
    replays will never re-invoke or re-bill the LLM for an already-completed draft.
    """
    activity.logger.info(
        "Running draft_proposal (model=%s, revision=%d)",
        req.model,
        req.revision,
    )
    activity.heartbeat({"stage": "calling_llm", "revision": req.revision})
    await asyncio.sleep(1.1)

    if req.revision == 0:
        summary = (
            f"Prepared initial proposal for: '{req.prompt[:100]}'. "
            f"Based on research findings ({req.findings[:85]}...), recommend executing a controlled, "
            "idempotent change after operator approval."
        )
        proposed_action = f"Execute policy-checked action for '{req.prompt[:60]}'"
    else:
        feedback_note = req.feedback or "Apply operator adjustments."
        summary = (
            f"Revision #{req.revision} incorporating reviewer feedback: '{feedback_note}'. "
            f"Updated scope for '{req.prompt[:80]}' with tightened guardrails and explicit rollback."
        )
        proposed_action = (
            f"[Rev {req.revision}] Execute revised action for '{req.prompt[:50]}' "
            f"(constraints: {feedback_note[:60]})"
        )

    return DraftProposal(
        revision=req.revision,
        summary=summary,
        proposed_action=proposed_action,
        estimated_impact="Medium — affects external state; protected by idempotency key & Saga rollback",
    )


@activity.defn
async def reserve_action(req: ActionReserveInput) -> ActionReservation:
    """
    Saga Step 1: Idempotently reserve resources before committing the external side effect.
    Safe under at-least-once delivery because repeated calls with the same idempotency_key
    return the exact same reservation.
    """
    activity.logger.info("Reserving external action (idempotency_key=%s)", req.idempotency_key)
    activity.heartbeat({"stage": "reserving", "key": req.idempotency_key})
    await asyncio.sleep(0.7)

    if req.idempotency_key in _RESERVATION_LEDGER:
        return _RESERVATION_LEDGER[req.idempotency_key]

    reservation = ActionReservation(
        reservation_id=_deterministic_token("res", req.idempotency_key),
        idempotency_key=req.idempotency_key,
        status="RESERVED",
    )
    _RESERVATION_LEDGER[req.idempotency_key] = reservation
    return reservation


@activity.defn
async def commit_action(req: ActionCommitInput) -> ActionCommitResult:
    """
    Saga Step 2: Commit the reserved external action.
    If `simulate_commit_failure` is True, raises a non-retryable business error to trigger
    deterministic Saga compensation (`compensate_action`) inside the workflow.
    """
    activity.logger.info(
        "Committing action (reservation_id=%s, idempotency_key=%s)",
        req.reservation_id,
        req.idempotency_key,
    )
    activity.heartbeat({"stage": "committing", "reservation_id": req.reservation_id})
    await asyncio.sleep(0.8)

    if req.simulate_commit_failure:
        raise ApplicationError(
            "Downstream target rejected commit due to policy conflict (non-retryable)",
            type="CommitRejectedError",
            non_retryable=True,
        )

    if req.idempotency_key in _COMMIT_LEDGER:
        return _COMMIT_LEDGER[req.idempotency_key]

    result = ActionCommitResult(
        action_id=_deterministic_token("act", req.idempotency_key),
        reservation_id=req.reservation_id,
        summary=f"Committed '{req.proposed_action}' (reservation {req.reservation_id}).",
    )
    _COMMIT_LEDGER[req.idempotency_key] = result
    return result


@activity.defn
async def compensate_action(req: ActionCompensateInput) -> str:
    """
    Saga Compensation Activity: Idempotently releases the reservation if commit fails
    or if the workflow is cancelled after reservation.
    """
    activity.logger.warning(
        "Running Saga compensation (reservation_id=%s, reason=%s)",
        req.reservation_id,
        req.reason,
    )
    activity.heartbeat({"stage": "compensating", "reservation_id": req.reservation_id})
    await asyncio.sleep(0.6)

    # Remove from simulated ledger if still present (idempotent if already rolled back)
    for key, reservation in list(_RESERVATION_LEDGER.items()):
        if reservation.reservation_id == req.reservation_id:
            _RESERVATION_LEDGER.pop(key, None)

    return f"Rolled back reservation {req.reservation_id} ({req.reason})."
