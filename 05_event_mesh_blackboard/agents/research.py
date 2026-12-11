# agents/research.py
import asyncio
import logging

from shared import (
    MESH_SUBJECT_PREFIX,
    SIMULATED_WORK_MS,
    BlackboardState,
    CaseStatus,
    MeshEvent,
    SpecialistFinding,
)

from .base import BaseMeshAgent

logger = logging.getLogger(__name__)


class ResearchAgent(BaseMeshAgent):
    """
    Independent domain-research specialist.
    Subscribes to `mesh.cases.*.triage.completed` in parallel with ComplianceAgent
    (zero direct coupling between them), posts its finding to the Blackboard via CAS,
    and emits `finding.research`.
    """

    role = "research"
    consumer_name = "agent-research"
    subscribe_subject = f"{MESH_SUBJECT_PREFIX}.*.triage.completed"

    async def handle_event(self, event: MeshEvent, delivery_attempt: int) -> None:
        state = await self.mesh.blackboard.get_case(event.case_id)
        if state is None:
            return

        if "research" in state.findings:
            logger.info("[%s] Research finding already posted for %s; idempotent skip", self.instance_id, event.case_id)
            return

        # Keep timing tight when simulate_cas_race=True so Research & Compliance genuinely collide on CAS
        delay_s = (SIMULATED_WORK_MS * 1.15) / 1000.0
        await asyncio.sleep(delay_s)

        text = f"{state.title} {state.description}".lower()
        if any(k in text for k in ("pii", "leak", "gdpr", "webhook", "export")):
            risk_score = 84
            summary = (
                f"Correlated {state.customer}'s report with 2 prior EU export-webhook misconfigurations; "
                "payload schema v2.4 omitted field-level redaction on optional metadata headers."
            )
            highlights = [
                "Matched historical incident INC-4108 (webhook payload field-filter regression).",
                "Affected scope likely isolated to async EU export consumers in the last 6 hours.",
                "Hotfix patch `redact-export-headers-v2` is already validated in staging.",
            ]
            actions = [
                "Rotate compromised webhook signing secret and deploy redaction hotfix.",
                "Export exact affected record IDs from EU audit logs for customer disclosure.",
            ]
        else:
            risk_score = 58
            summary = (
                f"Investigated telemetry and account history for {state.customer}; "
                "identified recurring latency spikes tied to peak batch ingestion windows."
            )
            highlights = [
                "Found 3 matching enterprise tickets over the last 90 days.",
                "Root cause narrows to unthrottled downstream webhook retries during peak load.",
                "Account tier entitles proactive engineering RCA within 24 hours.",
            ]
            actions = [
                "Enable adaptive rate limiting on account ingestion pipeline.",
                "Prepare customer-facing root-cause summary with remediation timeline.",
            ]

        finding = SpecialistFinding(
            role="research",
            summary=summary,
            risk_score=risk_score,
            highlights=highlights,
            recommended_actions=actions,
            producer=self.instance_id,
            delivery_attempt=delivery_attempt,
        )

        def _post_finding(bb: BlackboardState) -> tuple[bool, bool]:
            if "research" in bb.findings:
                return False, False
            bb.findings["research"] = finding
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
            "finding.research",
            {
                "role": "research",
                "risk_score": finding.risk_score,
                "cas_retries": cas_retries,
                "blackboard_revision": updated.revision,
            },
        )
