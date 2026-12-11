# agents/compliance.py
import asyncio
import logging

from shared import (
    MESH_SUBJECT_PREFIX,
    SIMULATED_WORK_MS,
    BlackboardState,
    CaseStatus,
    ComplianceFailMode,
    MeshEvent,
    SpecialistFinding,
)

from .base import BaseMeshAgent, TransientAgentError

logger = logging.getLogger(__name__)


class ComplianceAgent(BaseMeshAgent):
    """
    Independent policy & regulatory specialist.
    Subscribes to `mesh.cases.*.triage.completed` alongside ResearchAgent (fan-out).
    Demonstrates:
    - Parallel Blackboard CAS updates (competing with ResearchAgent on the same KV key).
    - JetStream explicit NAK backoff retries (`compliance_fail_mode="transient"`).
    - Retry budget exhaustion -> Dead-Letter Queue (`compliance_fail_mode="permanent"`).
    """

    role = "compliance"
    consumer_name = "agent-compliance"
    subscribe_subject = f"{MESH_SUBJECT_PREFIX}.*.triage.completed"

    async def handle_event(self, event: MeshEvent, delivery_attempt: int) -> None:
        state = await self.mesh.blackboard.get_case(event.case_id)
        if state is None:
            return

        if "compliance" in state.findings:
            logger.info(
                "[%s] Compliance finding already posted for %s; idempotent skip",
                self.instance_id,
                event.case_id,
            )
            return

        # Close in timing to ResearchAgent so concurrent CAS writes overlap naturally
        delay_s = (SIMULATED_WORK_MS * (1.15 if state.simulate_cas_race else 1.6)) / 1000.0
        await asyncio.sleep(delay_s)

        if state.compliance_fail_mode == ComplianceFailMode.TRANSIENT and delivery_attempt == 1:
            raise TransientAgentError(
                "Simulated upstream Policy Engine HTTP 429 rate limit on attempt #1 (auto-retrying)"
            )

        if state.compliance_fail_mode == ComplianceFailMode.PERMANENT:
            raise TransientAgentError(
                "Simulated permanent Policy Engine schema mismatch (poison-pill test)"
            )

        text = f"{state.title} {state.description}".lower()
        if any(k in text for k in ("pii", "gdpr", "breach", "leak", "eu")):
            risk_score = 91
            summary = (
                "GDPR Article 33 assessment triggered: potential EU personal data exposure requires "
                "DPO notification within 72 hours and documented containment evidence."
            )
            highlights = [
                "GDPR Art. 33 / Art. 34 disclosure clock applies if unredacted PII left EU boundary.",
                "SOC2 CC7.3 incident evidence bundle must be archived before ticket closure.",
                "Enterprise SLA credit cap requires VP Legal + Finance sign-off above $2,000.",
            ]
            actions = [
                "Open formal DPO privacy incident ticket and start 72-hour notification tracker.",
                "Attach immutable JetStream event audit log to compliance evidence locker.",
            ]
        else:
            risk_score = 42
            summary = (
                "Standard MSA & SLA policy check passed: no regulated PII exposure detected; "
                "automated credit tier falls within pre-approved customer success authority."
            )
            highlights = [
                "No GDPR/HIPAA reportable data categories referenced in case description.",
                "MSA Section 6.2 permits automated SLA remediation up to 10% monthly recurring revenue.",
            ]
            actions = [
                "Log policy-check attestation on the customer account ledger.",
                "Notify Account Executive if recurring SLA credits exceed quarterly threshold.",
            ]

        finding = SpecialistFinding(
            role="compliance",
            summary=summary,
            risk_score=risk_score,
            highlights=highlights,
            recommended_actions=actions,
            producer=self.instance_id,
            delivery_attempt=delivery_attempt,
        )

        def _post_finding(bb: BlackboardState) -> tuple[bool, bool]:
            if "compliance" in bb.findings:
                return False, False
            bb.findings["compliance"] = finding
            if bb.status in (CaseStatus.OPEN, CaseStatus.TRIAGED):
                bb.status = CaseStatus.IN_PROGRESS
            bb.last_hop_count = max(bb.last_hop_count, event.hop_count + 1)
            bb.add_contributor(self.instance_id)
            return True, True

        updated, cas_retries, wrote = await self.mesh.blackboard.mutate_cas(
            event.case_id,
            _post_finding,
            producer=self.instance_id,
        )
        if not wrote:
            return

        await self.publish_downstream(
            event,
            "finding.compliance",
            {
                "role": "compliance",
                "risk_score": finding.risk_score,
                "delivery_attempt": delivery_attempt,
                "cas_retries": cas_retries,
                "blackboard_revision": updated.revision,
            },
        )
