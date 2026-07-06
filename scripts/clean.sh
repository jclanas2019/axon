#!/usr/bin/env bash
set -euo pipefail
ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT_DIR"
rm -rf runtime-rust/target workers-python/.venv workers-python/.pytest_cache workers-python/.ruff_cache
find . -type d -name __pycache__ -prune -exec rm -rf {} +
echo "Cleaned Axon build/dev artifacts"
