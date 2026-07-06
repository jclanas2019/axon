#!/usr/bin/env bash
# Two-node NATS clustering smoke test. Requires:
#   - Cargo >= 1.85 (to compile the `nats` feature / async-nats)
#   - a running NATS server (e.g. `docker compose -f infra/docker-compose.yml up nats`)
#   - python3 with the `websockets` package
#
# Starts two runtimes against the same NATS, subscribes on node B, publishes on
# node A, and asserts the event crosses nodes.
set -euo pipefail
NATS_URL="${AXON_NATS_URL:-nats://127.0.0.1:4222}"
TOKEN="${AXON_AUTH_TOKEN:-devsecret}"

echo "building runtime with --features nats ..."
( cd runtime-rust && cargo build --features nats )
BIN=runtime-rust/target/debug/axon-runtime

AXON_NATS_URL="$NATS_URL" AXON_NODE_ID=node-a AXON_HOST=127.0.0.1 AXON_PORT=8080 \
  AXON_AUTH_TOKEN="$TOKEN" "$BIN" & A=$!
AXON_NATS_URL="$NATS_URL" AXON_NODE_ID=node-b AXON_HOST=127.0.0.1 AXON_PORT=8081 \
  AXON_AUTH_TOKEN="$TOKEN" "$BIN" & B=$!
sleep 1.5
trap 'kill $A $B 2>/dev/null || true' EXIT

python3 - "$TOKEN" << 'PY'
import asyncio, json, sys, websockets
tok = sys.argv[1]; H = {"Authorization": f"Bearer {tok}"}

async def ws_connect(url):
    # websockets >=14 renamed extra_headers -> additional_headers.
    try:
        return await websockets.connect(url, additional_headers=H)
    except TypeError:
        return await websockets.connect(url, extra_headers=H)

async def main():
    # subscriber on node B (8081), publisher on node A (8080)
    sub = await ws_connect("ws://127.0.0.1:8081/ws")
    await asyncio.sleep(0.3)
    pub = await ws_connect("ws://127.0.0.1:8080/ws")
    await pub.send(json.dumps({"topic": "cross.node", "payload": {"hi": 1}}))
    got = False
    try:
        for _ in range(20):
            ev = json.loads(await asyncio.wait_for(sub.recv(), timeout=0.5))
            if ev.get("topic") == "cross.node":
                got = True; break
    except asyncio.TimeoutError:
        pass
    await pub.close(); await sub.close()
    print("RESULT:", "PASS cross-node delivery" if got else "FAIL")
    sys.exit(0 if got else 1)

asyncio.run(main())
PY
