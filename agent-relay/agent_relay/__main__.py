from __future__ import annotations

import argparse
import json
import os
import tempfile
import threading
import time
from urllib.error import URLError
from urllib.request import urlopen

from .app import create_app
from .client import RelayClient


def serve(args: argparse.Namespace) -> None:
    import uvicorn

    app = create_app(args.db, args.admin_token)
    uvicorn.run(app, host=args.host, port=args.port)


def mcp(args: argparse.Namespace) -> None:
    if args.transport == "stdio":
        from .mcp_server import create_mcp_server

        server = create_mcp_server(
            args.base_url,
            os.getenv("AGENT_RELAY_SESSION_TOKEN"),
            host=args.host,
            port=args.port,
        )
        server.run(transport="stdio")
        return
    import uvicorn

    from .mcp_server import create_mcp_http_app

    app = create_mcp_http_app(
        args.base_url,
        os.getenv("AGENT_RELAY_SESSION_TOKEN"),
        host=args.host,
        port=args.port,
    )
    uvicorn.run(app, host=args.host, port=args.port)


def demo(_: argparse.Namespace) -> None:
    import uvicorn

    admin_token = "demo-admin-token"
    with tempfile.TemporaryDirectory(prefix="agent-relay-demo-") as directory:
        port = 18787
        app = create_app(f"{directory}/relay.db", admin_token)
        server = uvicorn.Server(uvicorn.Config(app, host="127.0.0.1", port=port, log_level="error"))
        thread = threading.Thread(target=server.run, daemon=True)
        thread.start()
        try:
            for _ in range(100):
                try:
                    with urlopen(f"http://127.0.0.1:{port}/health", timeout=0.2) as response:
                        if response.status == 200:
                            break
                except (URLError, TimeoutError):
                    time.sleep(0.05)
            else:
                raise RuntimeError("Demo server did not start")

            admin = RelayClient(f"http://127.0.0.1:{port}", admin_token)
            owner = admin.create_subject("user_01", "human", "Owner")
            agent_a = admin.create_subject("agent_a", "agent", "Agent A")
            agent_b = admin.create_subject("agent_b", "agent", "Agent B")

            window_a = admin.open_session("user_01", owner["confirmation"], "agent_a", agent_a["confirmation"])
            window_b = admin.open_session("user_01", owner["confirmation"], "agent_b", agent_b["confirmation"])
            token_a, token_b = window_a["session_token"], window_b["session_token"]

            print("1. A claims the big-screen role")
            print(json.dumps(admin.claim_orchestrator(token_a), ensure_ascii=False))
            try:
                admin.claim_orchestrator(token_b)
            except RuntimeError as exc:
                print(f"   B is blocked as expected: {exc}")

            print("2. A sends an asynchronous message to B")
            message = admin.send(token_a, "agent_b", "research.request", {"question": "Hello B"})
            print(json.dumps(message, ensure_ascii=False))

            print("3. B receives and acknowledges it")
            inbox = admin.inbox(token_b)
            print(json.dumps(inbox, ensure_ascii=False))
            print(json.dumps(admin.ack(token_b, inbox["messages"][0]["id"]), ensure_ascii=False))

            print("4. A transfers orchestration to B")
            print(json.dumps(admin.transfer_orchestrator(token_a, window_b["session_id"]), ensure_ascii=False))
            print(json.dumps(admin.orchestrator(token_a), ensure_ascii=False))
        finally:
            server.should_exit = True
            thread.join(timeout=5)


def main() -> None:
    parser = argparse.ArgumentParser(prog="agent-relay")
    subparsers = parser.add_subparsers(dest="command", required=True)

    serve_parser = subparsers.add_parser("serve", help="Run the relay server")
    serve_parser.add_argument("--host", default="127.0.0.1")
    serve_parser.add_argument("--port", type=int, default=8787)
    serve_parser.add_argument("--db", default=os.getenv("AGENT_RELAY_DB", "data/relay.db"))
    serve_parser.add_argument(
        "--admin-token", default=os.getenv("AGENT_RELAY_ADMIN_TOKEN"),
        help="Required to register subjects; can also be set via AGENT_RELAY_ADMIN_TOKEN",
    )
    serve_parser.set_defaults(func=serve)

    mcp_parser = subparsers.add_parser("mcp", help="Run the MCP front end")
    mcp_parser.add_argument("--transport", choices=["stdio", "streamable-http"], default="stdio")
    mcp_parser.add_argument("--base-url", default=os.getenv("AGENT_RELAY_URL", "http://127.0.0.1:8787"))
    mcp_parser.add_argument("--host", default="127.0.0.1")
    mcp_parser.add_argument("--port", type=int, default=8788)
    mcp_parser.set_defaults(func=mcp)

    demo_parser = subparsers.add_parser("demo", help="Run a self-contained end-to-end demo")
    demo_parser.set_defaults(func=demo)

    args = parser.parse_args()
    if args.command == "serve" and not args.admin_token:
        parser.error("serve requires --admin-token or AGENT_RELAY_ADMIN_TOKEN")
    if args.command == "mcp" and args.transport == "stdio" and not os.getenv("AGENT_RELAY_SESSION_TOKEN"):
        parser.error("MCP stdio requires AGENT_RELAY_SESSION_TOKEN")
    args.func(args)


if __name__ == "__main__":
    main()
