from __future__ import annotations

import argparse
import os

from .app import create_app


def serve(args: argparse.Namespace) -> None:
    import uvicorn
    app = create_app(args.db, args.admin_token)
    uvicorn.run(app, host=args.host, port=args.port)


def mcp(args: argparse.Namespace) -> None:
    if args.transport == "stdio":
        from .mcp_server import create_mcp_server
        server = create_mcp_server(
            args.base_url, os.getenv("AGENT_RELAY_SESSION_TOKEN"),
            host=args.host, port=args.port,
        )
        server.run(transport="stdio")
        return
    import uvicorn
    from .mcp_server import create_mcp_http_app
    app = create_mcp_http_app(
        args.base_url, os.getenv("AGENT_RELAY_SESSION_TOKEN"),
        host=args.host, port=args.port,
    )
    uvicorn.run(app, host=args.host, port=args.port)


def main() -> None:
    parser = argparse.ArgumentParser(prog="agent-relay")
    subparsers = parser.add_subparsers(dest="command", required=True)
    serve_parser = subparsers.add_parser("serve", help="Run the Relay REST service")
    serve_parser.add_argument("--host", default="127.0.0.1")
    serve_parser.add_argument("--port", type=int, default=8787)
    serve_parser.add_argument("--db", default=os.getenv("AGENT_RELAY_DB", "data/relay.db"))
    serve_parser.add_argument("--admin-token", default=os.getenv("AGENT_RELAY_ADMIN_TOKEN"))
    serve_parser.set_defaults(func=serve)
    mcp_parser = subparsers.add_parser("mcp", help="Run the Relay MCP front end")
    mcp_parser.add_argument("--transport", choices=["stdio", "streamable-http"], default="stdio")
    mcp_parser.add_argument("--base-url", default=os.getenv("AGENT_RELAY_URL", "http://127.0.0.1:8787"))
    mcp_parser.add_argument("--host", default="127.0.0.1")
    mcp_parser.add_argument("--port", type=int, default=8788)
    mcp_parser.set_defaults(func=mcp)
    args = parser.parse_args()
    if args.command == "serve" and not args.admin_token:
        parser.error("serve requires --admin-token or AGENT_RELAY_ADMIN_TOKEN")
    if args.command == "mcp" and args.transport == "stdio" and not os.getenv("AGENT_RELAY_SESSION_TOKEN"):
        parser.error("MCP stdio requires AGENT_RELAY_SESSION_TOKEN")
    args.func(args)


if __name__ == "__main__":
    main()
