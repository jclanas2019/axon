#!/usr/bin/env bash
set -euo pipefail
ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT_DIR"

if command -v cargo >/dev/null 2>&1; then
  cargo test --manifest-path runtime-rust/Cargo.toml --locked
fi

if [ -x workers-python/.venv/bin/pytest ]; then
  (cd workers-python && .venv/bin/pytest)
else
  echo "pytest not found in workers-python/.venv; run scripts/setup.sh first"
fi
