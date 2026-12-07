"""Reproducible HTTP benchmark. Run: python benchmarks/benchmark.py --output result.json"""
from __future__ import annotations

import argparse
import json
import statistics
import tempfile
import threading
import time
from pathlib import Path
from urllib.error import URLError
from urllib.request import urlopen

import httpx
import uvicorn

from agent_relay.app import create_app


def wait_ready(port: int) -> None:
    for _ in range(200):
        try:
            with urlopen(f"http://127.0.0.1:{port}/health", timeout=0.2) as response:
                if response.status == 200:
                    return
        except (URLError, TimeoutError):
            time.sleep(0.025)
    raise RuntimeError("server did not start")


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--messages", type=int, default=300)
    parser.add_argument("--batch-messages", type=int, default=3000)
    parser.add_argument("--workers", type=int, default=12)
    parser.add_argument("--runs", type=int, default=3)
    parser.add_argument("--port", type=int, default=18789)
    parser.add_argument("--output", type=Path)
    args = parser.parse_args()

    with tempfile.TemporaryDirectory(prefix="relay-bench-") as directory:
        app = create_app(f"{directory}/relay.db", "bench-admin-token")
        server = uvicorn.Server(uvicorn.Config(app, host="127.0.0.1", port=args.port, log_level="error"))
        thread = threading.Thread(target=server.run, daemon=True)
        thread.start()
        wait_ready(args.port)
        base = f"http://127.0.0.1:{args.port}"
        try:
            with httpx.Client(base_url=base, headers={"X-Admin-Token": "bench-admin-token"}) as client:
                a = client.post("/subjects", json={"subject_id": "a", "kind": "agent", "display_name": "A"}).json()
                b = client.post("/subjects", json={"subject_id": "b", "kind": "agent", "display_name": "B"}).json()
                sa = client.post("/sessions/open", json={
                    "subject_id": "a", "confirmation": a["confirmation"], "agent_id": "a",
                }).json()
                sb = client.post("/sessions/open", json={
                    "subject_id": "b", "confirmation": b["confirmation"], "agent_id": "b",
                }).json()
            token_a, token_b = sa["session_token"], sb["session_token"]

            def single_run():
                with httpx.Client(base_url=base, headers={"Authorization": f"Bearer {token_a}"}, timeout=30) as client:
                    for i in range(30):
                        client.post("/messages/send", json={"recipient_agent": "b", "topic": "bench", "payload": {"i": i}})
                        client.headers["Authorization"] = f"Bearer {token_b}"
                        box = client.get("/messages/inbox").json()
                        client.post("/messages/ack", json={"message_id": box["messages"][0]["id"]})
                        client.headers["Authorization"] = f"Bearer {token_a}"
                    start = time.perf_counter()
                    for i in range(args.messages):
                        client.post("/messages/send", json={"recipient_agent": "b", "topic": "bench", "payload": {"i": i, "data": "x" * 256}})
                        client.headers["Authorization"] = f"Bearer {token_b}"
                        box = client.get("/messages/inbox").json()
                        client.post("/messages/ack", json={"message_id": box["messages"][0]["id"]})
                        client.headers["Authorization"] = f"Bearer {token_a}"
                    return 3 * args.messages / (time.perf_counter() - start)

            def batch_run():
                with httpx.Client(base_url=base, headers={"Authorization": f"Bearer {token_a}"}, timeout=30) as a_client, \
                     httpx.Client(base_url=base, headers={"Authorization": f"Bearer {token_b}"}, timeout=30) as b_client:
                    start = time.perf_counter()
                    for offset in range(0, args.batch_messages, 1000):
                        items = [{"recipient_agent": "b", "topic": "bench", "payload": {"i": i}}
                                 for i in range(offset, min(offset + 1000, args.batch_messages))]
                        a_client.post("/messages/send_batch", json={"messages": items, "compact": True})
                        cursor = 0
                        while True:
                            box = b_client.get("/messages/inbox", params={"after_seq": cursor, "limit": 1000}).json()
                            if not box["messages"]:
                                break
                            b_client.post("/messages/ack_batch", json={"message_ids": [m["id"] for m in box["messages"]]})
                            cursor = box["next_cursor"]
                    return args.batch_messages / (time.perf_counter() - start)

            singles = [single_run() for _ in range(args.runs)]
            batches = [batch_run() for _ in range(args.runs)]
            result = {
                "single_ops_per_second_median": statistics.median(singles),
                "single_end_to_end_messages_per_second": statistics.median(singles) / 3,
                "batch_end_to_end_messages_per_second_median": statistics.median(batches),
                "batch_vs_single_speedup": statistics.median(batches) / (statistics.median(singles) / 3),
                "single_runs": singles,
                "batch_runs": batches,
            }
            text = json.dumps(result, indent=2)
            print(text)
            if args.output:
                args.output.write_text(text + "\n")
        finally:
            server.should_exit = True
            thread.join(timeout=5)


if __name__ == "__main__":
    main()
