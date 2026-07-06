#!/usr/bin/env bash
set -euo pipefail
ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT_DIR/workers-python"
if [ ! -d .venv ]; then
  python3 -m venv .venv
  .venv/bin/pip install --upgrade pip
  .venv/bin/pip install -e ".[dev]"
fi
export AXON_WS_URL="${AXON_WS_URL:-ws://127.0.0.1:8080/ws}"
# Run the example worker template; point AXON_WORKER_APP at your own app to customise.
export AXON_WORKER_APP="${AXON_WORKER_APP:-app:worker}"
cd "$ROOT_DIR/examples/python-worker"
exec "$ROOT_DIR/workers-python/.venv/bin/axon-worker" --app "$AXON_WORKER_APP"
