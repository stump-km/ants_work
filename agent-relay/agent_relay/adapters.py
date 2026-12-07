"""Model adapters used by the standalone Relay worker process."""
from __future__ import annotations

import json
import os
from typing import Any

import httpx


class OpenAICompatibleMessageAdapter:
    """Call an OpenAI-compatible Chat Completions endpoint for each inbox message.

    Gemini's OpenAI-compatible endpoint, OpenAI-compatible gateways, and local
    servers such as Ollama can be configured through environment variables.
    """

    def __init__(
        self,
        *,
        base_url: str | None = None,
        api_key: str | None = None,
        model: str | None = None,
        system_prompt: str | None = None,
        timeout: float = 120,
    ):
        self.base_url = (base_url or os.getenv(
            "AGENT_RELAY_LLM_BASE_URL", "https://api.openai.com/v1"
        )).rstrip("/")
        self.api_key = api_key if api_key is not None else os.getenv("AGENT_RELAY_LLM_API_KEY", "")
        self.model = model or os.getenv("AGENT_RELAY_LLM_MODEL", "")
        self.system_prompt = system_prompt or os.getenv(
            "AGENT_RELAY_SYSTEM_PROMPT",
            "You are an AI agent receiving a message through Agent Relay. "
            "Respond to the sender's request. Return a concise, useful answer.",
        )
        self.timeout = timeout
        if not self.model:
            raise ValueError("AGENT_RELAY_LLM_MODEL is required")

    async def __call__(self, message: dict[str, Any]) -> dict[str, Any]:
        payload = message.get("payload") or {}
        user_content = json.dumps(
            {
                "sender_agent": message.get("sender_agent"),
                "topic": message.get("topic"),
                "payload": payload,
            },
            ensure_ascii=False,
            separators=(",", ":"),
        )
        headers = {"Content-Type": "application/json"}
        if self.api_key:
            headers["Authorization"] = f"Bearer {self.api_key}"
        async with httpx.AsyncClient(timeout=self.timeout, trust_env=False) as client:
            response = await client.post(
                f"{self.base_url}/chat/completions",
                headers=headers,
                json={
                    "model": self.model,
                    "messages": [
                        {"role": "system", "content": self.system_prompt},
                        {"role": "user", "content": user_content},
                    ],
                },
            )
            response.raise_for_status()
            data = response.json()
        try:
            content = data["choices"][0]["message"]["content"]
        except (KeyError, IndexError, TypeError) as exc:
            raise RuntimeError("Model endpoint returned an invalid chat completion response") from exc
        if not isinstance(content, str) or not content.strip():
            raise RuntimeError("Model endpoint returned an empty response")
        return {
            "text": content,
            "model": data.get("model", self.model),
            "source_message_id": message["id"],
        }
