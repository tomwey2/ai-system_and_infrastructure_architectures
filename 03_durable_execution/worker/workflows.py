# worker/workflows.py
import asyncio
from datetime import timedelta

from temporalio import workflow
from temporalio.common import RetryPolicy
from temporalio.exceptions import ActivityError, ApplicationError

# Pass Pydantic models and activity modules through Temporal's deterministic workflow sandbox.
# All actual non-deterministic I/O happens exclusively inside Activities.
with workflow.unsafe.imports_passed_through():
    from shared import (
        MAX_REVISIONS,
        ActionCommitInput,
        ActionCompensateInput,
        ActionReserveInput,
        DecisionAck,
        DecisionAction,
        DraftInput,
        DraftProposal,
        HumanDecision,
        ResearchInput,
        ResearchResult,
        TimelineEntry,
        WorkflowInput,
        WorkflowPhase,
        WorkflowResult,
        WorkflowState,
    )
    from worker.activities import (
        commit_action,
        compensate_action,
        draft_proposal,
        research_context,
        reserve_action,
    )


DEFAULT_ACTIVITY_RETRY = RetryPolicy(
    initial_interval=timedelta(seconds=1),
    backoff_coefficient=2.0,
    maximum_interval=timedelta(seconds=15),
    maximum_attempts=4,
    non_retryable_error_types=["CommitRejectedError"],
)


@workflow.defn
class ResearchAndActionWorkflow:
    """
    Deterministic Durable AI Agent Workflow with Human-in-the-Loop (HITL) approval,
    cyclic revision feedback, durable timers, and Saga compensation.

    Determinism rules enforced by Temporal's sandbox:
    - Never call wall-clock time (`datetime.now`), `random`, or perform network I/O here.
    - Use `workflow.now()` for timestamps and `workflow.execute_activity(...)` for all side effects.
    - `workflow.wait_condition(...)` suspends execution durably without occupying worker memory.
    """

    def __init__(self) -> None:
        self._phase: WorkflowPhase = WorkflowPhase.QUEUED
        self._prompt: str = ""
        self._model: str = ""
        self._revision: int = 0
        self._research: ResearchResult | None = None
        self._draft: DraftProposal | None = None
        self._reservation_id: str | None = None
        self._needs_compensation: bool = False
        self._pending_decision: HumanDecision | None = None
        self._last_decision: HumanDecision | None = None
        self._result: str | None = None
        self._error: str | None = None
        self._timeline: list[TimelineEntry] = []

    def _record(self, phase: WorkflowPhase, detail: str) -> None:
        self._phase = phase
        self._timeline.append(
            TimelineEntry(
                timestamp=workflow.now().isoformat(),
                phase=phase,
                detail=detail,
            )
        )

    @workflow.query
    def get_state(self) -> WorkflowState:
        """Read-only synchronous inspection of the workflow's exact current state."""
        return WorkflowState(
            workflow_id=workflow.info().workflow_id,
            phase=self._phase,
            prompt=self._prompt,
            model=self._model,
            revision=self._revision,
            max_revisions=MAX_REVISIONS,
            research=self._research,
            draft=self._draft,
            reservation_id=self._reservation_id,
            last_decision=self._last_decision,
            result=self._result,
            error=self._error,
            timeline=list(self._timeline),
        )

    @workflow.update
    async def submit_decision(self, decision: HumanDecision) -> DecisionAck:
        """
        Validated synchronous Human-in-the-Loop decision (approve / revise / reject).
        Unlike fire-and-forget Signals, Temporal Updates validate input before mutating history
        and immediately return an acknowledgment to the caller.
        """
        self._pending_decision = decision
        self._last_decision = decision
        return DecisionAck(
            accepted=True,
            phase=self._phase,
            message=f"Decision '{decision.action.value}' by '{decision.reviewer}' accepted.",
        )

    @submit_decision.validator
    def _validate_decision(self, decision: HumanDecision) -> None:
        if self._phase != WorkflowPhase.WAITING_FOR_APPROVAL:
            raise ApplicationError(
                f"Workflow is in phase '{self._phase.value}', not waiting for approval.",
                type="InvalidPhaseError",
                non_retryable=True,
            )
        if self._pending_decision is not None:
            raise ApplicationError(
                "A decision has already been accepted and is being processed.",
                type="InvalidPhaseError",
                non_retryable=True,
            )
        if decision.action == DecisionAction.REVISE:
            if self._revision >= MAX_REVISIONS:
                raise ApplicationError(
                    f"Maximum revision limit ({MAX_REVISIONS}) reached; please approve or reject.",
                    type="RevisionLimitExceededError",
                    non_retryable=True,
                )
            if not (decision.comment and decision.comment.strip()):
                raise ApplicationError(
                    "Revision feedback comment is required when requesting a revision.",
                    type="ValidationError",
                    non_retryable=True,
                )

    async def _run_compensation(self, workflow_id: str, reason: str) -> str:
        """Execute Saga rollback if a reservation was already acquired."""
        assert self._reservation_id is not None
        self._record(
            WorkflowPhase.COMPENSATING,
            f"Compensating reservation {self._reservation_id} ({reason}).",
        )
        rollback_msg = await workflow.execute_activity(
            compensate_action,
            ActionCompensateInput(
                idempotency_key=f"{workflow_id}:compensate",
                reservation_id=self._reservation_id,
                reason=reason,
            ),
            start_to_close_timeout=timedelta(seconds=30),
            heartbeat_timeout=timedelta(seconds=10),
            retry_policy=RetryPolicy(
                initial_interval=timedelta(seconds=1),
                backoff_coefficient=2.0,
                maximum_attempts=10,
            ),
        )
        self._needs_compensation = False
        return rollback_msg

    @workflow.run
    async def run(self, req: WorkflowInput) -> WorkflowResult:
        wf_id = workflow.info().workflow_id
        self._prompt = req.prompt
        self._model = req.model
        self._record(WorkflowPhase.QUEUED, "Workflow started and durably persisted in Temporal.")

        try:
            # Step 1: Research / context gathering with automatic retries on transient errors
            self._record(WorkflowPhase.RESEARCHING, "Running research_context activity.")
            self._research = await workflow.execute_activity(
                research_context,
                ResearchInput(
                    prompt=req.prompt,
                    simulate_flaky_tool=req.simulate_flaky_tool,
                ),
                start_to_close_timeout=timedelta(seconds=30),
                heartbeat_timeout=timedelta(seconds=10),
                retry_policy=DEFAULT_ACTIVITY_RETRY,
            )
            self._record(
                WorkflowPhase.RESEARCHING,
                f"Research completed in {self._research.attempts_used} attempt(s) "
                f"({len(self._research.sources)} sources).",
            )

            # Step 2 & 3: Cyclic Draft -> Durable HITL Approval Loop
            feedback: str | None = None
            while True:
                self._record(
                    WorkflowPhase.DRAFTING,
                    f"Generating proposal draft (revision #{self._revision}) via {req.model}.",
                )
                self._draft = await workflow.execute_activity(
                    draft_proposal,
                    DraftInput(
                        prompt=req.prompt,
                        model=req.model,
                        findings=self._research.findings,
                        revision=self._revision,
                        feedback=feedback,
                    ),
                    start_to_close_timeout=timedelta(seconds=30),
                    heartbeat_timeout=timedelta(seconds=10),
                    retry_policy=DEFAULT_ACTIVITY_RETRY,
                )

                # Durable pause: zero worker CPU/RAM pinned while waiting (minutes, hours, or days).
                # Even if all workers restart right now, Temporal replays up to this exact line.
                self._pending_decision = None
                self._record(
                    WorkflowPhase.WAITING_FOR_APPROVAL,
                    f"Paused durably for human decision on revision #{self._revision} "
                    f"(timeout: {req.approval_timeout_seconds}s).",
                )
                try:
                    await workflow.wait_condition(
                        lambda: self._pending_decision is not None,
                        timeout=timedelta(seconds=req.approval_timeout_seconds),
                    )
                except TimeoutError:
                    self._error = (
                        f"Approval wait timed out after {req.approval_timeout_seconds}s."
                    )
                    self._record(WorkflowPhase.TIMED_OUT, self._error)
                    return WorkflowResult(
                        workflow_id=wf_id,
                        phase=WorkflowPhase.TIMED_OUT,
                        revision=self._revision,
                        error=self._error,
                    )

                decision = self._pending_decision
                assert decision is not None

                if decision.action == DecisionAction.REJECT:
                    reason = decision.comment or "No reason provided."
                    self._result = f"Proposal rejected by {decision.reviewer}: {reason}"
                    self._record(WorkflowPhase.REJECTED, self._result)
                    return WorkflowResult(
                        workflow_id=wf_id,
                        phase=WorkflowPhase.REJECTED,
                        revision=self._revision,
                        result=self._result,
                    )

                if decision.action == DecisionAction.REVISE:
                    feedback = decision.comment
                    self._revision += 1
                    self._record(
                        WorkflowPhase.DRAFTING,
                        f"Reviewer '{decision.reviewer}' requested revision #{self._revision}: {feedback}",
                    )
                    continue

                # Approved! Exit HITL loop and proceed to idempotent execution.
                self._record(
                    WorkflowPhase.EXECUTING,
                    f"Approved by '{decision.reviewer}'. Executing external action with Saga guard.",
                )
                break

            # Step 4: Idempotent Saga execution (Reserve -> Commit, with Compensation on failure)
            assert self._draft is not None
            reservation = await workflow.execute_activity(
                reserve_action,
                ActionReserveInput(
                    idempotency_key=f"{wf_id}:reserve",
                    proposed_action=self._draft.proposed_action,
                ),
                start_to_close_timeout=timedelta(seconds=30),
                heartbeat_timeout=timedelta(seconds=10),
                retry_policy=DEFAULT_ACTIVITY_RETRY,
            )
            self._reservation_id = reservation.reservation_id
            self._needs_compensation = True
            self._record(
                WorkflowPhase.EXECUTING,
                f"Reserved external action ({reservation.reservation_id}). Committing...",
            )

            try:
                commit_res = await workflow.execute_activity(
                    commit_action,
                    ActionCommitInput(
                        idempotency_key=f"{wf_id}:commit",
                        reservation_id=reservation.reservation_id,
                        proposed_action=self._draft.proposed_action,
                        simulate_commit_failure=req.simulate_commit_failure,
                    ),
                    start_to_close_timeout=timedelta(seconds=30),
                    heartbeat_timeout=timedelta(seconds=10),
                    retry_policy=DEFAULT_ACTIVITY_RETRY,
                )
                self._needs_compensation = False
            except ActivityError as exc:
                # Saga rollback: deterministically compensate the already-completed reservation
                cause_msg = str(exc.cause) if exc.cause else str(exc)
                rollback_msg = await self._run_compensation(wf_id, reason=cause_msg)
                self._error = f"Commit failed: {cause_msg}. Saga rollback: {rollback_msg}"
                self._record(WorkflowPhase.COMPENSATED_FAILURE, self._error)
                return WorkflowResult(
                    workflow_id=wf_id,
                    phase=WorkflowPhase.COMPENSATED_FAILURE,
                    revision=self._revision,
                    error=self._error,
                )

            self._result = f"{commit_res.summary} (action_id={commit_res.action_id})"
            self._record(WorkflowPhase.COMPLETED, self._result)
            return WorkflowResult(
                workflow_id=wf_id,
                phase=WorkflowPhase.COMPLETED,
                revision=self._revision,
                result=self._result,
            )

        except asyncio.CancelledError:
            workflow.logger.info("Cancellation requested for workflow %s", wf_id)
            if self._needs_compensation and self._reservation_id is not None:
                await self._run_compensation(wf_id, reason="workflow cancelled")
            self._error = "Workflow cancelled by operator."
            self._record(WorkflowPhase.CANCELLED, self._error)
            # Always re-raise CancelledError so Temporal records execution status as CANCELED
            raise
