# agents/main.py
import argparse
import asyncio
import logging
import signal

from mesh import EventMeshClient

from .base import BaseMeshAgent
from .compliance import ComplianceAgent
from .notifier import NotifierAgent
from .research import ResearchAgent
from .synthesizer import SynthesizerAgent
from .triage import TriageAgent

logging.basicConfig(level=logging.INFO, format="%(asctime)s [MESH] %(levelname)s %(message)s")
logger = logging.getLogger(__name__)

AGENT_CLASSES: dict[str, type[BaseMeshAgent]] = {
    "triage": TriageAgent,
    "research": ResearchAgent,
    "compliance": ComplianceAgent,
    "synthesizer": SynthesizerAgent,
    "notifier": NotifierAgent,
}


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Run autonomous specialist agents connected to the NATS JetStream Event Mesh & Blackboard."
    )
    parser.add_argument(
        "--only",
        nargs="+",
        choices=sorted(AGENT_CLASSES.keys()),
        default=None,
        help="Run only the selected specialist agent(s) in this process (default: all 5 agents).",
    )
    parser.add_argument(
        "--instance-id",
        default=None,
        help="Optional explicit instance suffix (useful when scaling multiple competing consumers).",
    )
    return parser.parse_args()


async def run_agents(selected_roles: list[str], instance_id: str | None = None) -> None:
    mesh = EventMeshClient()
    client_label = f"agents-{'-'.join(selected_roles)}"
    await mesh.connect(client_name=client_label)

    agents: list[BaseMeshAgent] = []
    for role in selected_roles:
        cls = AGENT_CLASSES[role]
        resolved_id = f"{role}-{instance_id}" if instance_id else None
        agents.append(cls(mesh, instance_id=resolved_id))

    loop = asyncio.get_running_loop()

    def _signal_handler() -> None:
        logger.info("Shutdown signal received; draining %d agent(s)...", len(agents))
        for agent in agents:
            agent.request_stop()

    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, _signal_handler)
        except NotImplementedError:
            pass

    logger.info(
        "Starting %d autonomous mesh agent(s): %s",
        len(agents),
        ", ".join(a.instance_id for a in agents),
    )

    try:
        await asyncio.gather(*(agent.run() for agent in agents))
    finally:
        await mesh.close()
        logger.info("Mesh agent process exited cleanly.")


def main() -> None:
    args = parse_args()
    roles = args.only if args.only else list(AGENT_CLASSES.keys())
    asyncio.run(run_agents(roles, instance_id=args.instance_id))


if __name__ == "__main__":
    main()
