"""Support-desk client — send a message as a customer and print the triage result.

Usage:
    python client.py "I was charged twice this month, please help"
    python client.py                       # uses a default message

Connects as a customer (tenant ``acme``), publishes ``support.message.created``,
and waits for the ``support.message.created.processed`` reply from a triage
worker.
"""

from __future__ import annotations

import asyncio
import json
import os
import sys

import websockets

URL = os.getenv("AXON_WS_URL", "ws://127.0.0.1:8080/ws")
TOKEN = os.getenv("CUSTOMER_TOKEN", "cust-acme")
HEADERS = {"Authorization": f"Bearer {TOKEN}"}


async def ws_connect(url: str):
    # websockets >= 14 renamed extra_headers -> additional_headers.
    try:
        return await websockets.connect(url, additional_headers=HEADERS)
    except TypeError:
        return await websockets.connect(url, extra_headers=HEADERS)


async def main() -> int:
    text = " ".join(sys.argv[1:]) or "I was charged twice this month, please help!"
    ws = await ws_connect(URL)
    try:
        await ws.send(json.dumps({"topic": "support.message.created", "payload": {"text": text}}))
        print(f"> sent: {text}\n")
        for _ in range(40):
            try:
                raw = await asyncio.wait_for(ws.recv(), timeout=0.5)
            except asyncio.TimeoutError:
                continue
            event = json.loads(raw)
            if event.get("topic") == "support.message.created.processed":
                p = event["payload"]
                print("< triage result:")
                print(f"    category:        {p['category']}")
                print(f"    priority:        {p['priority']}")
                print(f"    handled_by:      {p['handled_by']}")
                print(f"    suggested_reply: {p['suggested_reply']}")
                return 0
        print("! no triage result received (are the workers running?)")
        return 1
    finally:
        await ws.close()


if __name__ == "__main__":
    raise SystemExit(asyncio.run(main()))
