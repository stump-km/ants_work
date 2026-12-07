"""Standalone long-running message worker entry point."""
from __future__ import annotations

import asyncio
import logging
import os
import signal

from .adapters import OpenAICompatibleMessageAdapter
from .runner import MCPMessageRunner


async def run_worker() -> None:
    logging.basicConfig(
        level=os.getenv("AGENT_RELAY_LOG_LEVEL", "INFO").upper(),
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
    )
    token = os.getenv("AGENT_RELAY_SESSION_TOKEN")
    if not token:
        raise RuntimeError("AGENT_RELAY_SESSION_TOKEN is required")
    adapter = OpenAICompatibleMessageAdapter()
    runner = MCPMessageRunner(
        os.getenv("AGENT_RELAY_MCP_URL", "http://127.0.0.1:8788/mcp"),
        token,
        adapter,
        adapter=os.getenv("AGENT_RELAY_ADAPTER", "openai-compatible"),
        capabilities=["message-execution", "auto-reply"],
        batch_size=int(os.getenv("AGENT_RELAY_BATCH_SIZE", "5")),
        wait_seconds=int(os.getenv("AGENT_RELAY_WAIT_SECONDS", "25")),
        reconnect_seconds=float(os.getenv("AGENT_RELAY_RECONNECT_SECONDS", "2")),
        reply_topic=os.getenv("AGENT_RELAY_REPLY_TOPIC", "message.reply"),
        auto_reply=os.getenv("AGENT_RELAY_AUTO_REPLY", "true").lower() not in {"0", "false", "no"},
    )
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, runner.stop)
        except NotImplementedError:
            pass
    try:
        await runner.run_forever()
    finally:
        runner.stop()


def main() -> None:
    asyncio.run(run_worker())


if __name__ == "__main__":
    main()
