# axon-worker

Python worker layer for the [Axon runtime](../README.md). Connects to the Rust
gateway over WebSocket, dispatches messages to typed handlers with bounded
concurrency and per-message deadlines, and supervises its own connection.

```bash
pip install -e ".[dev]"
axon-worker              # or: python -m axon_worker
```

Configuration is read from the environment (`AXON_WS_URL`, `PYTHON_WORKER_NAME`,
`AXON_AUTH_TOKEN`, `AXON_MAX_CONCURRENCY`, `AXON_HANDLER_TIMEOUT`, …); see
`axon_worker/settings.py`.
