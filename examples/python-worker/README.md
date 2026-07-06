# Example: Python worker

A minimal worker built on the `axon-worker` SDK. `app.py` defines a worker
instance and its handlers; the SDK's runner serves it.

```bash
# 1) install the SDK (locally, or `pip install axon-worker` once published)
pip install -e ../../workers-python

# 2) run this worker against a running gateway
AXON_WS_URL=ws://127.0.0.1:8080/ws axon-worker --app app:worker
#   or:  AXON_WORKER_APP=app:worker python -m axon_worker
```

The SDK never ships application handlers — you own `app.py`. Swap the body of
`on_chat` for your model/tool calls.
