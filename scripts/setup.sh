#!/usr/bin/env bash
set -euo pipefail
ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT_DIR"

if [ ! -f .env ]; then
  cp .env.example .env
  echo "Created .env from .env.example"
fi

if command -v python3 >/dev/null 2>&1; then
  python3 -m venv workers-python/.venv
  workers-python/.venv/bin/pip install --upgrade pip
  workers-python/.venv/bin/pip install -e "workers-python[dev]"
  echo "Python package installed in workers-python/.venv"
else
  echo "python3 not found; skipped Python setup"
fi

if command -v cargo >/dev/null 2>&1; then
  cargo fetch --manifest-path runtime-rust/Cargo.toml
  echo "Rust dependencies fetched"
else
  echo "cargo not found; skipped Rust dependency fetch"
fi
