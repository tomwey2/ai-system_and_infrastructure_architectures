# actor/generator.py
import asyncio
from collections.abc import AsyncIterator

from shared import TOKEN_DELAY_MS, TurnRecord, TurnRole, TurnStatus


def _build_response_text(
    prompt: str,
    turns: list[TurnRecord],
    scratchpad: str,
    verbose: bool,
    was_barge_in: bool,
) -> str:
    """Synthesize a deterministic, context-aware response for local demos.

    Incorporates:
    - Whether the user just barged in mid-sentence (voice-agent pivot behavior)
    - Live shared collaborative scratchpad notes pinned inside the actor
    - Prior conversation turn count held in the actor's in-memory state
    """
    prior_assistant_turns = [t for t in turns if t.role == TurnRole.ASSISTANT]
    prior_interrupted = any(t.status == TurnStatus.INTERRUPTED for t in prior_assistant_turns[-2:])
    clean_scratchpad = scratchpad.strip()

    segments: list[str] = []

    if was_barge_in:
        segments.append(
            "Got it—stopping the previous response immediately and pivoting to your interruption."
        )
    elif prior_interrupted:
        segments.append("Continuing cleanly from where we paused earlier.")

    segments.append(f'Addressing "{prompt.strip()}":')

    if clean_scratchpad:
        preview = clean_scratchpad.replace("\n", " ")[:140]
        if len(clean_scratchpad) > 140:
            preview += "..."
        segments.append(
            f'Using the live shared scratchpad context ("{preview}"), '
            "all connected peers in this actor see the same synchronized state with zero broker hops."
        )
    else:
        segments.append(
            "This session actor holds your conversation history directly in RAM and streams deltas "
            "over a persistent WebSocket without routing through an external queue or broker."
        )

    if verbose:
        segments.append(
            "Because generation runs as a cancellable coroutine inside the actor's single-threaded "
            "event loop, you can interrupt me right now—either with the Interrupt button, the Escape "
            "key, or by typing a new message mid-sentence. The actor will cancel this stream in "
            "milliseconds, commit only the exact partial text you already saw as an INTERRUPTED "
            "turn in SQLite, broadcast the cut-off to every connected tab, and immediately start "
            "answering your new prompt without race conditions or stale token leaks."
        )
    else:
        turn_count = len(turns)
        segments.append(
            f"Session memory now tracks {turn_count} message(s); try interrupting a long response "
            "or opening a second browser tab on this same session ID to watch real-time fan-out."
        )

    return " ".join(segments)


async def stream_agent_response(
    *,
    prompt: str,
    turns: list[TurnRecord],
    scratchpad: str,
    verbose: bool = False,
    was_barge_in: bool = False,
    token_delay_ms: int = TOKEN_DELAY_MS,
) -> AsyncIterator[str]:
    """Stream tokens incrementally with clean cancellation points for barge-in."""
    full_text = _build_response_text(
        prompt=prompt,
        turns=turns,
        scratchpad=scratchpad,
        verbose=verbose,
        was_barge_in=was_barge_in,
    )
    words = full_text.split(" ")
    delay_seconds = max(token_delay_ms, 0) / 1000.0

    # Minimal simulated time-to-first-token
    await asyncio.sleep(min(delay_seconds, 0.02))

    for index, word in enumerate(words):
        chunk = word if index == 0 else f" {word}"
        yield chunk
        if delay_seconds > 0:
            await asyncio.sleep(delay_seconds)
