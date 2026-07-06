#!/usr/bin/env bash
set -euo pipefail
ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT_DIR/runtime-rust"
export AXON_HOST="${AXON_HOST:-127.0.0.1}"
export AXON_PORT="${AXON_PORT:-8080}"
export RUST_LOG="${RUST_LOG:-info}"
cargo run
