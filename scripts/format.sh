#!/usr/bin/env bash
set -euo pipefail
ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT_DIR"
command -v cargo >/dev/null 2>&1 && (cd runtime-rust && cargo fmt)
if [ -x workers-python/.venv/bin/ruff ]; then
  (cd workers-python && .venv/bin/ruff check --fix . && .venv/bin/ruff format .)
fi
