# agents/triage.py
import asyncio
import logging

from shared import (
    MESH_SUBJECT_PREFIX,
    SIMULATED_WORK_MS,
    BlackboardState,
    CaseStatus,
    MeshEvent,
    Severity,
    TriageAssessment,
)

from .base import BaseMeshAgent

logger = logging.getLogger(__name__)


class TriageAgent(BaseMeshAgent):
    """
    Autonomous intake classifier.
    Subscribes to `mesh.cases.*.intake.submitted`, enriches the shared Blackboard
    with severity + required specialist roles, and publishes `triage.completed`.
    """

    role = "triage"
    consumer_name = "agent-triage"
    subscribe_subject = f"{MESH_SUBJECT_PREFIX}.*.intake.submitted"

    async def handle_event(self, event: MeshEvent, delivery_attempt: int) -> None:
        state = await self.mesh.blackboard.get_case(event.case_id)
        if state is None:
            logger.warning("[%s] Case %s not found on blackboard; skipping", self.instance_id, event.case_id)
            return

        # Idempotent guard for at-least-once delivery
        if state.triage is not None:
            logger.info("[%s] Case %s already triaged; idempotent skip", self.instance_id, event.case_id)
            return

        await asyncio.sleep(SIMULATED_WORK_MS / 1000.0)

        text = f"{state.title} {state.description}".lower()
        if any(k in text for k in ("pii", "breach", "gdpr", "leak", "exfiltration", "security")):
            severity = Severity.CRITICAL
            category = "Privacy & Security Incident"
            rationale = "Detected potential PII/regulatory exposure; parallel technical research & compliance review required."
        elif any(k in text for k in ("outage", "sla", "downtime", "credit", "refund", "billing")):
            severity = Severity.HIGH
            category = "Enterprise SLA & Commercial Escalation"
            rationale = "Detected enterprise SLA/financial impact; requires precedent research and contract compliance verification."
        else:
            severity = Severity.MEDIUM
            category = "Operational Investigation"
            rationale = "Standard multi-domain inquiry routed to parallel research and policy verification specialists."

        assessment = TriageAssessment(
            severity=severity,
            category=category,
            required_specialists=["research", "compliance"],
            routing_rationale=rationale,
            producer=self.instance_id,
        )

        def _apply_triage(bb: BlackboardState) -> tuple[bool, bool]:
            if bb.triage is not None:
                return False, False
            bb.triage = assessment
            if bb.status == CaseStatus.OPEN:
                bb.status = CaseStatus.TRIAGED
            bb.last_hop_count = max(bb.last_hop_count, event.hop_count + 1)
            bb.add_contributor(self.instance_id)
            return True, True

        updated, _, wrote = await self.mesh.blackboard.mutate_cas(
            event.case_id,
            _apply_triage,
            producer=self.instance_id,
        )
        if not wrote:
            return

        await self.publish_downstream(
            event,
            "triage.completed",
            {
                "severity": assessment.severity.value,
                "category": assessment.category,
                "required_specialists": assessment.required_specialists,
                "blackboard_revision": updated.revision,
            },
        )
