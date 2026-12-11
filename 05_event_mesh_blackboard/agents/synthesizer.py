# agents/synthesizer.py
import asyncio
import logging

from shared import (
    MESH_SUBJECT_PREFIX,
    SIMULATED_WORK_MS,
    BlackboardState,
    CaseStatus,
    MeshEvent,
    SynthesisDecision,
)

from .base import BaseMeshAgent

logger = logging.getLogger(__name__)


class SynthesizerAgent(BaseMeshAgent):
    """
    Choreographed Blackboard Convergence agent.

    Subscribes to `mesh.cases.*.finding.*`. Whenever *any* specialist posts a finding,
    it inspects the shared Blackboard to see if all `required_specialists` have now
    contributed. If not, it simply ACKs and waits—no central orchestrator required!
    Once all required slots are populated, it atomically commits the final synthesis
    via CAS (preventing double-synthesis) and publishes `terminal.converged`.
    """

    role = "synthesizer"
    consumer_name = "agent-synthesizer"
    subscribe_subject = f"{MESH_SUBJECT_PREFIX}.*.finding.*"

    async def handle_event(self, event: MeshEvent, delivery_attempt: int) -> None:
        state = await self.mesh.blackboard.get_case(event.case_id)
        if state is None or state.triage is None:
            return

        if state.synthesis is not None:
            logger.info("[%s] Case %s already converged; idempotent skip", self.instance_id, event.case_id)
            return

        required = state.triage.required_specialists
        missing = [role for role in required if role not in state.findings]
        if missing:
            logger.info(
                "[%s] Blackboard not yet converged for %s (have=%s, waiting=%s)",
                self.instance_id,
                event.case_id,
                sorted(state.findings.keys()),
                missing,
            )
            return

        await asyncio.sleep((SIMULATED_WORK_MS * 0.8) / 1000.0)

        # Build synthesis from the converged blackboard findings
        scores = [f.risk_score for f in state.findings.values()]
        combined_risk = round(sum(scores) / max(len(scores), 1))
        merged_actions: list[str] = []
        for role in required:
            finding = state.findings.get(role)
            if finding:
                for act in finding.recommended_actions:
                    if act not in merged_actions:
                        merged_actions.append(act)

        if state.notes:
            merged_actions.append(f"Incorporate operator addendum ({len(state.notes)} note(s) on blackboard).")

        severity = state.triage.severity.value
        headline = (
            f"[{severity}] Converged Action Plan for {state.customer} "
            f"(Risk {combined_risk}/100 · {len(state.findings)}/{len(required)} Specialists)"
        )
        recommendation = (
            f"Synthesized autonomous findings from {', '.join(sorted(state.findings.keys()))}. "
            + (
                "Immediate containment, DPO escalation, and executive SLA review are recommended."
                if combined_risk >= 75
                else "Proceed with standard engineering remediation and pre-approved SLA credit workflow."
            )
        )
        confidence = round(min(0.97, 0.82 + 0.05 * len(state.findings)), 2)

        def _commit_synthesis(bb: BlackboardState) -> tuple[bool, SynthesisDecision | None]:
            # Re-verify inside CAS closure so concurrent finding events cannot double-synthesize
            if bb.synthesis is not None or bb.triage is None:
                return False, None
            if any(role not in bb.findings for role in bb.triage.required_specialists):
                return False, None

            decision = SynthesisDecision(
                headline=headline,
                recommendation=recommendation,
                confidence=confidence,
                combined_risk_score=combined_risk,
                action_plan=merged_actions,
                contributors=sorted(set(bb.contributors + [self.instance_id])),
                producer=self.instance_id,
            )
            bb.synthesis = decision
            bb.status = CaseStatus.CONVERGED
            bb.dlq = None
            bb.last_hop_count = max(bb.last_hop_count, event.hop_count + 1)
            bb.add_contributor(self.instance_id)
            return True, decision

        updated, cas_retries, committed = await self.mesh.blackboard.mutate_cas(
            event.case_id,
            _commit_synthesis,
            producer=self.instance_id,
        )
        if committed is None:
            logger.info("[%s] Another synthesis won CAS for %s; skipping duplicate publish", self.instance_id, event.case_id)
            return

        await self.publish_downstream(
            event,
            "terminal.converged",
            {
                "headline": committed.headline,
                "combined_risk_score": committed.combined_risk_score,
                "confidence": committed.confidence,
                "cas_retries": cas_retries,
                "blackboard_revision": updated.revision,
            },
        )
