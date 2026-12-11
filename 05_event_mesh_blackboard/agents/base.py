# agents/base.py
import asyncio
import logging
import uuid
from abc import ABC, abstractmethod
from typing import Any

from nats.aio.msg import Msg
from nats.errors import TimeoutError as NATSTimeoutError
from nats.js.api import AckPolicy, ConsumerConfig, DeliverPolicy

from mesh import CaseNotFoundError, EventMeshClient
from shared import (
    AGENT_ACK_WAIT_SECONDS,
    AGENT_MAX_DELIVER,
    AGENT_RETRY_DELAY_SECONDS,
    BlackboardState,
    CaseStatus,
    DLQRecord,
    MeshEvent,
    case_subject,
)

logger = logging.getLogger(__name__)


class TransientAgentError(Exception):
    """Retryable failure: agent NAKs with backoff until JetStream max_deliver is exhausted."""


class NonRetryableAgentError(Exception):
    """Permanent poison-pill error: terminate redelivery immediately and route to DLQ."""


class BaseMeshAgent(ABC):
    """
    Base class for autonomous, decoupled agents participating in the Event Mesh & Blackboard.

    Each agent:
    - Owns its own JetStream durable pull consumer (enabling competing-consumer horizontal scale).
    - Enforces hop-count loop protection to stop runaway decentralized agent cycles.
    - Uses explicit ACK / delayed NAK retry / DLQ escalation semantics.
    - Never references or calls another agent directly.
    """

    role: str = "base"
    consumer_name: str = "agent-base"
    subscribe_subject: str = ""
    check_hop_limit: bool = True

    def __init__(
        self,
        mesh: EventMeshClient,
        *,
        instance_id: str | None = None,
        max_deliver: int = AGENT_MAX_DELIVER,
    ) -> None:
        self.mesh = mesh
        self.instance_id = instance_id or f"{self.role}-{uuid.uuid4().hex[:6]}"
        self.max_deliver = max_deliver
        self._stop_event = asyncio.Event()

    def request_stop(self) -> None:
        self._stop_event.set()

    async def publish_downstream(
        self,
        parent: MeshEvent,
        event_type: str,
        payload: dict[str, Any],
    ) -> MeshEvent:
        """Emit a causally linked downstream event with incremented hop_count."""
        child = MeshEvent(
            case_id=parent.case_id,
            causation_id=parent.event_id,
            event_type=event_type,
            subject=case_subject(parent.case_id, event_type),
            producer=self.instance_id,
            hop_count=parent.hop_count + 1,
            max_hops=parent.max_hops,
            payload=payload,
        )
        seq = await self.mesh.publish_event(child)
        logger.info(
            "[%s] Published %s (seq=%d, hop=%d/%d, causation=%s)",
            self.instance_id,
            child.subject,
            seq,
            child.hop_count,
            child.max_hops,
            child.causation_id,
        )
        return child

    async def escalate_to_dlq(self, event: MeshEvent, reason: str, delivery_attempt: int) -> None:
        """Record DLQ state on the Blackboard via CAS and emit a terminal.dlq event."""
        dlq_record = DLQRecord(
            failed_agent=self.instance_id,
            failed_subject=event.subject,
            failed_event_id=event.event_id,
            reason=reason,
            delivery_attempts=delivery_attempt,
        )

        def _mark_dlq(state: BlackboardState) -> tuple[bool, None]:
            state.status = CaseStatus.ESCALATED_DLQ
            state.dlq = dlq_record
            state.last_hop_count = max(state.last_hop_count, event.hop_count)
            state.add_contributor(self.instance_id)
            return True, None

        try:
            await self.mesh.blackboard.mutate_cas(
                event.case_id,
                _mark_dlq,
                producer=self.instance_id,
            )
        except CaseNotFoundError:
            logger.warning("[%s] Case %s disappeared before DLQ recording", self.instance_id, event.case_id)

        dlq_event = MeshEvent(
            case_id=event.case_id,
            causation_id=event.event_id,
            event_type="terminal.dlq",
            subject=case_subject(event.case_id, "terminal.dlq"),
            producer=self.instance_id,
            hop_count=event.hop_count,
            max_hops=event.max_hops,
            payload={
                "failed_agent": self.instance_id,
                "failed_subject": event.subject,
                "failed_event_id": event.event_id,
                "reason": reason,
                "delivery_attempts": delivery_attempt,
            },
        )
        await self.mesh.publish_event(dlq_event)
        logger.warning(
            "[%s] Escalated case=%s to DLQ (attempts=%d): %s",
            self.instance_id,
            event.case_id,
            delivery_attempt,
            reason,
        )

    @abstractmethod
    async def handle_event(self, event: MeshEvent, delivery_attempt: int) -> None:
        """Process a single mesh event; mutate Blackboard via CAS and optionally publish downstream."""

    async def _process_message(self, msg: Msg) -> None:
        delivery_attempt = msg.metadata.num_delivered if msg.metadata else 1
        try:
            event = MeshEvent.model_validate_json(msg.data)
        except Exception as exc:
            logger.error("[%s] Poison-pill malformed JSON on %s: %s", self.instance_id, msg.subject, exc)
            await msg.term()
            return

        if self.check_hop_limit and event.hop_count >= event.max_hops:
            reason = (
                f"Loop guard tripped by {self.instance_id}: "
                f"hop_count={event.hop_count} reached max_hops={event.max_hops}"
            )
            await self.escalate_to_dlq(event, reason=reason, delivery_attempt=delivery_attempt)
            await msg.term()
            return

        try:
            await self.handle_event(event, delivery_attempt)
            await msg.ack()
        except NonRetryableAgentError as exc:
            await self.escalate_to_dlq(event, reason=str(exc), delivery_attempt=delivery_attempt)
            await msg.term()
        except TransientAgentError as exc:
            if delivery_attempt >= self.max_deliver:
                await self.escalate_to_dlq(
                    event,
                    reason=f"Exhausted {delivery_attempt}/{self.max_deliver} deliveries: {exc}",
                    delivery_attempt=delivery_attempt,
                )
                await msg.term()
            else:
                delay = round(AGENT_RETRY_DELAY_SECONDS * delivery_attempt, 2)
                logger.warning(
                    "[%s] Transient error on case=%s (attempt %d/%d); NAK with %.2fs backoff: %s",
                    self.instance_id,
                    event.case_id,
                    delivery_attempt,
                    self.max_deliver,
                    delay,
                    exc,
                )
                await msg.nak(delay=delay)
        except Exception as exc:
            logger.exception(
                "[%s] Unexpected error on case=%s (attempt %d/%d)",
                self.instance_id,
                event.case_id,
                delivery_attempt,
                self.max_deliver,
            )
            if delivery_attempt >= self.max_deliver:
                await self.escalate_to_dlq(
                    event,
                    reason=f"Unhandled error after {delivery_attempt} attempts: {exc}",
                    delivery_attempt=delivery_attempt,
                )
                await msg.term()
            else:
                await msg.nak(delay=AGENT_RETRY_DELAY_SECONDS)

    async def run(self) -> None:
        """Subscribe via durable pull consumer and process events until stopped."""
        sub = await self.mesh.js.pull_subscribe(
            subject=self.subscribe_subject,
            durable=self.consumer_name,
            stream=self.mesh.stream_name,
            config=ConsumerConfig(
                durable_name=self.consumer_name,
                filter_subject=self.subscribe_subject,
                ack_policy=AckPolicy.EXPLICIT,
                ack_wait=AGENT_ACK_WAIT_SECONDS,
                max_deliver=self.max_deliver,
                deliver_policy=DeliverPolicy.ALL,
            ),
        )
        logger.info(
            "[%s] Ready | durable=%s | filter=%s | max_deliver=%d",
            self.instance_id,
            self.consumer_name,
            self.subscribe_subject,
            self.max_deliver,
        )

        while not self._stop_event.is_set():
            try:
                msgs = await sub.fetch(batch=4, timeout=1.0)
            except (NATSTimeoutError, TimeoutError):
                continue
            except asyncio.CancelledError:
                break
            except Exception as exc:
                logger.warning("[%s] Pull fetch error: %s", self.instance_id, exc)
                await asyncio.sleep(0.5)
                continue

            for msg in msgs:
                if self._stop_event.is_set():
                    await msg.nak()
                    break
                await self._process_message(msg)

        logger.info("[%s] Stopped cleanly", self.instance_id)
