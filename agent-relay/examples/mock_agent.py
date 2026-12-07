"""Generic mock agent. Run with AGENT_RELAY_SESSION_TOKEN and AGENT_RELAY_MCP_URL."""
from __future__ import annotations

import asyncio
import os

from agent_relay.runner import MCPAgentRunner


async def execute(task: dict) -> dict:
    await asyncio.sleep(0.5)
    return {
        "agent": "mock",
        "received_topic": task["topic"],
        "payload": task["payload"],
        "attempt": task["attempt"],
    }


async def main() -> None:
    runner = MCPAgentRunner(
        os.getenv("AGENT_RELAY_MCP_URL", "http://127.0.0.1:8788/mcp"),
        os.environ["AGENT_RELAY_SESSION_TOKEN"],
        execute,
        adapter="mock",
        capabilities=["echo", "testing"],
    )
    try:
        if os.getenv("RUN_ONCE") == "1":
            print(await runner.run_once(wait_seconds=5))
        else:
            await runner.run_forever()
    finally:
        runner.stop()


if __name__ == "__main__":
    asyncio.run(main())
