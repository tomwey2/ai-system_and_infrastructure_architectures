# agents/notifier.py
import json
import logging
import uuid

import httpx

from shared import (
    MESH_SUBJECT_PREFIX,
    BlackboardState,
    MeshEvent,
    WebhookReceipt,
    sign_webhook_payload,
)

from .base import BaseMeshAgent

logger = logging.getLogger(__name__)


class NotifierAgent(BaseMeshAgent):
    """
    Decoupled terminal observer & outbound Webhook dispatcher.

    Subscribes to `mesh.cases.*.terminal.*` (catching both `terminal.converged`
    and `terminal.dlq`). Delivers an HMAC-SHA256-signed HTTP POST callback to the
    case's `webhook_url`, appends the delivery receipt onto the Blackboard via CAS,
    and emits `webhook.dispatched`.

    Can be stopped, upgraded, or deployed independently—JetStream preserves all
    undelivered terminal events and replays them as soon as this agent comes online.
    """

    role = "notifier"
    consumer_name = "agent-notifier"
    subscribe_subject = f"{MESH_SUBJECT_PREFIX}.*.terminal.*"
    check_hop_limit = False

    async def handle_event(self, event: MeshEvent, delivery_attempt: int) -> None:
        state = await self.mesh.blackboard.get_case(event.case_id)
        if state is None:
            return

        if not state.webhook_url:
            logger.info("[%s] Case %s has no webhook_url configured; skipping", self.instance_id, event.case_id)
            return

        # Idempotent guard: avoid re-sending a webhook already recorded for this terminal event_id
        if any(r.delivery_id == event.event_id for r in state.webhook_receipts):
            logger.info(
                "[%s] Webhook already dispatched for case=%s event=%s; idempotent skip",
                self.instance_id,
                event.case_id,
                event.event_id,
            )
            return

        body_obj = {
            "delivery_id": event.event_id,
            "case_id": state.case_id,
            "event_type": event.event_type,
            "status": state.status.value,
            "title": state.title,
            "customer": state.customer,
            "blackboard_revision": state.revision,
            "cas_conflicts": state.cas_conflicts,
            "synthesis": state.synthesis.model_dump() if state.synthesis else None,
            "dlq": state.dlq.model_dump() if state.dlq else None,
        }
        body_bytes = json.dumps(body_obj, separators=(",", ":"), sort_keys=True).encode("utf-8")
        signature = sign_webhook_payload(body_bytes)

        status_code: int | None = None
        delivered = False
        error_text: str | None = None

        try:
            async with httpx.AsyncClient(timeout=5.0) as client:
                resp = await client.post(
                    state.webhook_url,
                    content=body_bytes,
                    headers={
                        "Content-Type": "application/json",
                        "X-Mesh-Signature": signature,
                        "X-Mesh-Delivery-Id": event.event_id,
                        "X-Mesh-Case-Id": state.case_id,
                        "X-Mesh-Event-Type": event.event_type,
                    },
                )
                status_code = resp.status_code
                delivered = 200 <= resp.status_code < 300
                if not delivered:
                    error_text = f"HTTP {resp.status_code}: {resp.text[:200]}"
        except Exception as exc:
            error_text = str(exc)

        receipt = WebhookReceipt(
            delivery_id=event.event_id or f"wh-{uuid.uuid4().hex[:8]}",
            target_url=state.webhook_url,
            event_type=event.event_type,
            status_code=status_code,
            delivered=delivered,
            signature_header=signature[:24] + "...",
            error=error_text,
            dispatched_by=self.instance_id,
        )

        def _append_receipt(bb: BlackboardState) -> tuple[bool, bool]:
            if any(r.delivery_id == receipt.delivery_id for r in bb.webhook_receipts):
                return False, False
            bb.webhook_receipts.append(receipt)
            bb.add_contributor(self.instance_id)
            return True, True

        _, _, wrote = await self.mesh.blackboard.mutate_cas(
            event.case_id,
            _append_receipt,
            producer=self.instance_id,
        )
        if not wrote:
            return

        await self.publish_downstream(
            event,
            "webhook.dispatched",
            {
                "delivery_id": receipt.delivery_id,
                "target_url": receipt.target_url,
                "delivered": receipt.delivered,
                "status_code": receipt.status_code,
                "error": receipt.error,
            },
        )
