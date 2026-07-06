#!/usr/bin/env bash
HERE="$(cd "$(dirname "$0")" && pwd)"
if [ -f "$HERE/.pids" ]; then
  while read -r pid; do kill "$pid" 2>/dev/null || true; done < "$HERE/.pids"
  rm -f "$HERE/.pids"
fi
# safety net for anything orphaned
pkill -f "target/debug/axon-runtime" 2>/dev/null || true
pkill -f "axon_worker.app" 2>/dev/null || true
pkill -f "http.server 8090" 2>/dev/null || true
echo "stopped"
