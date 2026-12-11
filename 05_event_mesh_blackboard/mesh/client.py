# mesh/client.py
import logging

import nats
from nats.aio.client import Client as NATSClient
from nats.js import JetStreamContext
from nats.js.api import (
    AckPolicy,
    ConsumerConfig,
    DeliverPolicy,
    KeyValueConfig,
    RetentionPolicy,
    StorageType,
    StreamConfig,
)
from nats.js.errors import BucketNotFoundError, NotFoundError

from shared import (
    BLACKBOARD_BUCKET,
    MESH_STREAM_NAME,
    MESH_SUBJECT_PREFIX,
    NATS_MONITOR_URL,
    NATS_URL,
    ConsumerTopology,
    MeshEvent,
    MeshEventRecord,
    MeshTopologyResponse,
    case_wildcard_subject,
)

from .blackboard import BlackboardStore

logger = logging.getLogger(__name__)


class EventMeshClient:
    """Thin NATS JetStream wrapper managing both the Event Mesh stream and KV Blackboard."""

    def __init__(
        self,
        nats_url: str = NATS_URL,
        stream_name: str = MESH_STREAM_NAME,
        subject_prefix: str = MESH_SUBJECT_PREFIX,
        blackboard_bucket: str = BLACKBOARD_BUCKET,
    ) -> None:
        self.nats_url = nats_url
        self.stream_name = stream_name
        self.subject_prefix = subject_prefix
        self.blackboard_bucket = blackboard_bucket

        self._nc: NATSClient | None = None
        self._js: JetStreamContext | None = None
        self._blackboard: BlackboardStore | None = None

    @property
    def nc(self) -> NATSClient:
        if self._nc is None:
            raise RuntimeError("EventMeshClient is not connected")
        return self._nc

    @property
    def js(self) -> JetStreamContext:
        if self._js is None:
            raise RuntimeError("EventMeshClient is not connected")
        return self._js

    @property
    def blackboard(self) -> BlackboardStore:
        if self._blackboard is None:
            raise RuntimeError("EventMeshClient is not connected")
        return self._blackboard

    async def connect(self, client_name: str = "mesh-client") -> None:
        self._nc = await nats.connect(
            servers=[self.nats_url],
            name=client_name,
            connect_timeout=5,
            max_reconnect_attempts=-1,
        )
        self._js = self._nc.jetstream()
        await self._ensure_stream()
        kv = await self._ensure_blackboard_bucket()
        self._blackboard = BlackboardStore(kv)
        logger.info(
            "Connected to NATS JetStream (%s) | stream=%s | blackboard=%s",
            self.nats_url,
            self.stream_name,
            self.blackboard_bucket,
        )

    async def close(self) -> None:
        if self._nc is not None and not self._nc.is_closed:
            await self._nc.drain()
        self._nc = None
        self._js = None
        self._blackboard = None

    async def _ensure_stream(self) -> None:
        subject_pattern = f"{self.subject_prefix}.>"
        try:
            await self.js.stream_info(self.stream_name)
        except NotFoundError:
            await self.js.add_stream(
                StreamConfig(
                    name=self.stream_name,
                    description="Decentralized multi-agent event mesh stream",
                    subjects=[subject_pattern],
                    storage=StorageType.FILE,
                    retention=RetentionPolicy.LIMITS,
                    max_age=86400.0,
                    duplicate_window=120.0,
                )
            )
            logger.info("Created JetStream stream '%s' for subjects '%s'", self.stream_name, subject_pattern)

    async def _ensure_blackboard_bucket(self):
        try:
            return await self.js.key_value(self.blackboard_bucket)
        except BucketNotFoundError:
            kv = await self.js.create_key_value(
                KeyValueConfig(
                    bucket=self.blackboard_bucket,
                    description="Shared multi-agent blackboard with CAS revisioning",
                    history=15,
                    storage=StorageType.FILE,
                )
            )
            logger.info("Created JetStream KV bucket '%s'", self.blackboard_bucket)
            return kv

    async def publish_event(self, event: MeshEvent) -> int:
        """Publish an event onto the JetStream mesh with Nats-Msg-Id deduplication."""
        payload = event.model_dump_json().encode("utf-8")
        ack = await self.js.publish(
            subject=event.subject,
            payload=payload,
            headers={
                "Nats-Msg-Id": event.event_id,
                "X-Case-Id": event.case_id,
                "X-Producer": event.producer,
            },
        )
        return ack.seq

    async def list_case_events(self, case_id: str, limit: int = 200) -> list[MeshEventRecord]:
        """Read the ordered JetStream event history for a specific case without waiting for timeouts."""
        wildcard = case_wildcard_subject(case_id)
        info = await self.js.stream_info(self.stream_name, subjects_filter=wildcard)
        matching_subjects = info.state.subjects or {}
        expected_total = sum(matching_subjects.values())
        if expected_total == 0:
            return []

        to_fetch = min(expected_total, limit)
        sub = await self.js.pull_subscribe(
            subject=wildcard,
            stream=self.stream_name,
            config=ConsumerConfig(
                deliver_policy=DeliverPolicy.ALL,
                ack_policy=AckPolicy.NONE,
            ),
        )
        records: list[MeshEventRecord] = []
        try:
            remaining = to_fetch
            while remaining > 0:
                batch_size = min(remaining, 64)
                try:
                    msgs = await sub.fetch(batch=batch_size, timeout=0.5)
                except TimeoutError:
                    break
                for msg in msgs:
                    event = MeshEvent.model_validate_json(msg.data)
                    records.append(
                        MeshEventRecord(
                            **event.model_dump(),
                            stream_seq=msg.metadata.sequence.stream,
                            delivery_attempt=msg.metadata.num_delivered,
                        )
                    )
                remaining -= len(msgs)
                if msgs and msgs[-1].metadata.num_pending == 0:
                    break
        finally:
            try:
                await sub.unsubscribe()
            except Exception:
                pass

        records.sort(key=lambda r: r.stream_seq)
        return records

    async def get_topology(self) -> MeshTopologyResponse:
        """Inspect live JetStream stream metrics, active durable consumers, and Blackboard count."""
        info = await self.js.stream_info(self.stream_name)
        raw_consumers = await self.js.consumers_info(self.stream_name)

        consumers: list[ConsumerTopology] = []
        for c in raw_consumers:
            # Skip ephemeral inspection consumers (e.g., SSE observers)
            if not c.config.durable_name:
                continue
            consumers.append(
                ConsumerTopology(
                    name=c.name,
                    filter_subject=c.config.filter_subject or f"{self.subject_prefix}.>",
                    num_pending=c.num_pending,
                    num_ack_pending=c.num_ack_pending,
                    delivered_stream_seq=c.delivered.stream_seq if c.delivered else 0,
                    ack_floor_stream_seq=c.ack_floor.stream_seq if c.ack_floor else 0,
                )
            )
        consumers.sort(key=lambda c: c.name)

        kv_keys = await self.blackboard.count_keys()
        return MeshTopologyResponse(
            stream_name=self.stream_name,
            stream_subjects=list(info.config.subjects or []),
            stream_messages=info.state.messages,
            stream_bytes=info.state.bytes,
            blackboard_bucket=self.blackboard_bucket,
            blackboard_keys=kv_keys,
            consumers=consumers,
            nats_monitor_url=NATS_MONITOR_URL,
        )
