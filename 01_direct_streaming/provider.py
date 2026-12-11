# provider.py
import asyncio
import json
import logging
from collections.abc import AsyncGenerator
from typing import Protocol

import httpx

logger = logging.getLogger(__name__)


class UpstreamProviderError(Exception):
    """Raised when the upstream LLM provider returns an HTTP or streaming error."""


class LLMProvider(Protocol):
    name: str

    def stream_completion(
        self,
        messages: list[dict[str, str]],
        model: str,
        request_id: str,
    ) -> AsyncGenerator[str, None]: ...


class MockLLMProvider:
    """
    Zero-dependency simulated LLM provider for local testing.
    Mimics realistic Time-To-First-Token (TTFT) latency and token-by-token streaming,
    and logs when the BFF aborts the upstream stream early on client disconnect.
    """

    name = "mock"

    async def stream_completion(
        self,
        messages: list[dict[str, str]],
        model: str,
        request_id: str,
    ) -> AsyncGenerator[str, None]:
        user_prompt = next(
            (m["content"] for m in reversed(messages) if m["role"] == "user"),
            "",
        )
        has_rag = any(m["role"] == "system" and "Retrieved context:" in m["content"] for m in messages)

        response_text = (
            f"Direct BFF answer for '{user_prompt[:45]}': "
            + (
                "Grounded in retrieved context snippets, "
                if has_rag
                else ""
            )
            + "synchronous direct streaming relays LLM tokens 1:1 over a single HTTP "
            "connection with minimal Time-To-First-Token and zero broker overhead. "
            "If the client disconnects mid-response, the BFF immediately aborts this "
            "upstream stream so no additional tokens are generated or billed."
        )
        words = response_text.split(" ")
        sent = 0
        completed = False

        try:
            # Simulate initial model prefill / Time-To-First-Token latency
            await asyncio.sleep(0.35)

            for i, word in enumerate(words):
                await asyncio.sleep(0.06)
                token = word if i == len(words) - 1 else word + " "
                sent += 1
                yield token

            completed = True
        finally:
            if not completed:
                logger.info(
                    "Upstream mock stream aborted early (request_id=%s, sent=%d/%d tokens)",
                    request_id,
                    sent,
                    len(words),
                )


class OpenAICompatibleProvider:
    """
    Streams chat completions from any OpenAI-compatible HTTP API (OpenAI, LiteLLM,
    vLLM, Ollama) using a shared pooled httpx.AsyncClient.
    API credentials stay strictly inside the BFF and are never exposed to the browser.
    """

    name = "openai-compatible"

    def __init__(self, client: httpx.AsyncClient, base_url: str, api_key: str) -> None:
        self._client = client
        self._base_url = base_url
        self._api_key = api_key

    async def stream_completion(
        self,
        messages: list[dict[str, str]],
        model: str,
        request_id: str,
    ) -> AsyncGenerator[str, None]:
        url = f"{self._base_url}/chat/completions"
        headers = {
            "Authorization": f"Bearer {self._api_key}",
            "Content-Type": "application/json",
            "Accept": "text/event-stream",
            "X-Request-ID": request_id,
        }
        body = {
            "model": model,
            "messages": messages,
            "stream": True,
        }

        completed = False
        try:
            # Exiting this context manager (e.g., via upstream.aclose() on client disconnect)
            # immediately closes the upstream HTTP stream so the provider stops generating.
            async with self._client.stream("POST", url, headers=headers, json=body) as response:
                if response.status_code >= 400:
                    error_body = (await response.aread()).decode("utf-8", errors="replace")
                    raise UpstreamProviderError(
                        f"Upstream provider returned HTTP {response.status_code}: {error_body[:300]}"
                    )

                async for line in response.aiter_lines():
                    if not line or line.startswith(":"):
                        continue
                    if not line.startswith("data:"):
                        continue

                    raw_payload = line[len("data:") :].strip()
                    if raw_payload == "[DONE]":
                        completed = True
                        break

                    try:
                        chunk = json.loads(raw_payload)
                    except json.JSONDecodeError:
                        continue

                    choices = chunk.get("choices") or []
                    if not choices:
                        continue

                    delta = choices[0].get("delta", {}).get("content")
                    if delta:
                        yield delta
        except httpx.HTTPError as exc:
            raise UpstreamProviderError(f"Upstream connection error: {exc}") from exc
        finally:
            if not completed:
                logger.info("Upstream HTTP stream closed early (request_id=%s)", request_id)


async def retrieve_context(query: str) -> list[dict[str, str]]:
    """
    Placeholder for a fast single-step RAG lookup (e.g., pgvector, Qdrant, or Elasticsearch).
    In Direct Streaming, retrieval must stay sub-second to preserve low Time-To-First-Token.
    """
    await asyncio.sleep(0.15)
    return [
        {
            "source": "architecture-notes/direct-streaming.md",
            "snippet": "Direct Streaming (BFF) optimizes for minimal TTFT on runs under 30 seconds.",
        },
        {
            "source": "runbooks/proxy-timeouts.md",
            "snippet": f"Disable proxy buffering (X-Accel-Buffering: no) for streaming query '{query[:30]}'.",
        },
    ]
