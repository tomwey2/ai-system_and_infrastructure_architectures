# worker/main.py
import asyncio
import logging
import signal

from temporalio.client import Client
from temporalio.contrib.pydantic import pydantic_data_converter
from temporalio.worker import Worker

from shared import TASK_QUEUE, TEMPORAL_ADDRESS, TEMPORAL_NAMESPACE
from worker.activities import (
    commit_action,
    compensate_action,
    draft_proposal,
    research_context,
    reserve_action,
)
from worker.workflows import ResearchAndActionWorkflow

logging.basicConfig(level=logging.INFO, format="%(asctime)s [WORKER] %(levelname)s %(message)s")
logger = logging.getLogger(__name__)


async def main() -> None:
    logger.info(
        "Connecting Temporal worker (address=%s, namespace=%s, task_queue=%s)",
        TEMPORAL_ADDRESS,
        TEMPORAL_NAMESPACE,
        TASK_QUEUE,
    )
    client = await Client.connect(
        TEMPORAL_ADDRESS,
        namespace=TEMPORAL_NAMESPACE,
        data_converter=pydantic_data_converter,
    )

    worker = Worker(
        client,
        task_queue=TASK_QUEUE,
        workflows=[ResearchAndActionWorkflow],
        activities=[
            research_context,
            draft_proposal,
            reserve_action,
            commit_action,
            compensate_action,
        ],
    )

    stop_event = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, stop_event.set)

    async def run_worker() -> None:
        logger.info("Temporal worker polling task queue '%s'...", TASK_QUEUE)
        await worker.run()

    worker_task = asyncio.create_task(run_worker())
    await stop_event.wait()

    logger.info("Shutdown signal received; draining active workflow/activity tasks...")
    await worker.shutdown()
    await worker_task
    logger.info("Worker stopped cleanly.")


if __name__ == "__main__":
    asyncio.run(main())
