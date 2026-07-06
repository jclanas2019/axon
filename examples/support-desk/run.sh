#!/usr/bin/env bash
# Bring up the support-desk demo: runtime + 3 triage workers (a consumer group)
# + 1 audit worker. Requires the SDK installed:  pip install -e ../../workers-python
set -euo pipefail
HERE="$(cd "$(dirname "$0")" && pwd)"
ROOT="$(cd "$HERE/../.." && pwd)"
PIDFILE="$HERE/.pids"

# Clean up anything a previous run left behind (avoids "address already in use"
# and orphaned workers), then start fresh.
if [ -f "$PIDFILE" ]; then
  while read -r pid; do kill "$pid" 2>/dev/null || true; done < "$PIDFILE"
fi
pkill -f "target/debug/axon-runtime" 2>/dev/null || true
pkill -f "axon_worker.app" 2>/dev/null || true
sleep 0.5
: > "$PIDFILE"

BIN="$ROOT/runtime-rust/target/debug/axon-runtime"
if [ ! -x "$BIN" ]; then echo "building runtime..."; ( cd "$ROOT/runtime-rust" && cargo build ); fi

# Ensure the worker SDK is importable (install it if not). We invoke workers via
# `python3 -m axon_worker.app` so we never depend on a console script on PATH.
if ! python3 -c "import axon_worker" >/dev/null 2>&1; then
  echo "installing worker SDK (pip install -e $ROOT/workers-python)..."
  pip install -e "$ROOT/workers-python" >/dev/null || {
    echo "could not install the SDK automatically. Run: pip install -e $ROOT/workers-python"; exit 1; }
fi
WORKER=(python3 -m axon_worker.app)

# One customer tenant (acme) + admin workers (support). Workers are admin so a
# customer's message reaches them across tenants; the triage group shares load.
export AXON_AUTH_TOKENS='[
 {"token":"cust-acme","id":"acme-user","tenant":"acme","scopes":["publish","control"]},
 {"token":"cust-globex","id":"globex-user","tenant":"globex","scopes":["publish","control"]},
 {"token":"dash-tok","id":"dashboard","tenant":"support","scopes":["admin"]},
 {"token":"triage-tok","id":"triage","tenant":"support","scopes":["admin"]},
 {"token":"audit-tok","id":"audit","tenant":"support","scopes":["admin"]}
]'

AXON_HOST=127.0.0.1 AXON_PORT=8080 RUST_LOG=warn "$BIN" >"$HERE/runtime.log" 2>&1 & RT=$!
echo $RT >> "$PIDFILE"
sleep 1.2
if ! kill -0 "$RT" 2>/dev/null; then
  echo "runtime failed to start (port 8080 already in use?). See $HERE/runtime.log"
  echo "free it with:  pkill -f target/debug/axon-runtime   (or: lsof -ti tcp:8080 | xargs kill)"
  exit 1
fi

export PYTHONPATH="$HERE"
export AXON_WS_URL="ws://127.0.0.1:8080/ws"
for i in 1 2 3; do
  AXON_AUTH_TOKEN=triage-tok AXON_WORKER_GROUP=triage PYTHON_WORKER_NAME="triage-$i" \
    "${WORKER[@]}" --app triage:worker >"$HERE/triage-$i.log" 2>&1 & echo $! >> "$PIDFILE"
done
AXON_AUTH_TOKEN=audit-tok PYTHON_WORKER_NAME=audit \
  "${WORKER[@]}" --app audit:worker >"$HERE/audit.log" 2>&1 & echo $! >> "$PIDFILE"
sleep 1.2

# serve the live dashboard (static file) on :8090
pkill -f "http.server 8090" 2>/dev/null || true
( cd "$HERE" && python3 -m http.server 8090 --bind 127.0.0.1 >"$HERE/dashboard.log" 2>&1 ) & echo $! >> "$PIDFILE"

echo "up: runtime :8080  +  3 triage workers (group 'triage')  +  1 audit worker"
echo
echo "  ▶  open the live dashboard:  http://127.0.0.1:8090/dashboard.html"
echo "     (click 'Simulate traffic' to watch tickets flow and the load balance)"
echo
echo "  ▶  observability dashboard:  http://127.0.0.1:8090/observability.html"
echo "     (throughput + reliability from /metrics.json, and live distributed traces)"
echo
echo "  or send one from the CLI:"
echo "     CUSTOMER_TOKEN=cust-acme python3 $HERE/client.py \"I was charged twice\""
echo "  stop: $HERE/stop.sh"
