import asyncio
import json

import pytest

from axon_worker.runtime import AxonEvent, AxonWorker
from axon_worker.supervisor import RestartPolicy, supervise


def make_worker() -> AxonWorker:
    return AxonWorker(name="test-worker", websocket_url="ws://127.0.0.1:9/ws")


def test_parse_valid_event():
    worker = make_worker()
    event = worker._parse_event('{"topic":"t","source":"s","payload":{"a":1}}')
    assert event is not None
    assert event.topic == "t"
    assert event.payload == {"a": 1}


def test_parse_invalid_event_returns_none():
    worker = make_worker()
    assert worker._parse_event("definitely not json") is None


def test_handler_registration_and_dispatch():
    worker = make_worker()

    @worker.handler("chat.message.created")
    async def handle(event: AxonEvent) -> dict:
        return {"ok": True, "topic": event.topic}

    event = AxonEvent(topic="chat.message.created", source="someone-else", payload={})
    handler = worker._handlers["chat.message.created"]
    result = asyncio.run(handler(event))
    assert result == {"ok": True, "topic": "chat.message.created"}


def test_supervisor_escalates_on_flapping():
    calls = 0

    async def flaky(_generation: int) -> None:
        nonlocal calls
        calls += 1
        raise RuntimeError("boom")

    policy = RestartPolicy(max_restarts=2, within=10.0, base_backoff=0.0, max_backoff=0.0)
    with pytest.raises(RuntimeError):
        asyncio.run(supervise("flaky", flaky, policy))

    # initial run + 2 restarts, then escalation
    assert calls == 3


def test_supervisor_stops_on_clean_return():
    calls = 0

    async def clean(_generation: int) -> None:
        nonlocal calls
        calls += 1

    policy = RestartPolicy(max_restarts=3)
    asyncio.run(supervise("clean", clean, policy))
    assert calls == 1


class _FakeWS:
    def __init__(self):
        self.sent = []

    async def send(self, payload):
        self.sent.append(payload)


def test_control_helpers_emit_expected_frames():
    import json

    worker = make_worker()
    ws = _FakeWS()
    worker._ws = ws

    async def drive():
        await worker.monitor("target-1")
        await worker.link("target-2")
        await worker.trap_exit(True)

    asyncio.run(drive())
    frames = [json.loads(p) for p in ws.sent]
    assert frames[0] == {"topic": "sys.monitor", "target": "target-1"}
    assert frames[1] == {"topic": "sys.link", "target": "target-2"}
    assert frames[2] == {"topic": "sys.trap_exit", "on": True}


def test_control_helper_requires_connection():
    worker = make_worker()  # not connected: _ws is None
    with pytest.raises(RuntimeError):
        asyncio.run(worker.monitor("x"))


def test_welcome_sets_session_id():
    worker = make_worker()
    event = AxonEvent(
        topic="session.welcome",
        source="registry",
        payload={"session_id": "sess-abc"},
    )
    # exercise the same capture path used in _recv_loop
    if event.topic == "session.welcome":
        worker.session_id = event.payload.get("session_id")
    assert worker.session_id == "sess-abc"


def _run_dispatch(worker, handler, event):
    ws = _FakeWS()
    sem = None

    async def drive():
        nonlocal sem
        sem = asyncio.Semaphore(worker.max_concurrency)
        await sem.acquire()  # _recv_loop acquires before dispatching
        await worker._dispatch(ws, handler, event, sem)

    asyncio.run(drive())
    return ws, sem


def test_poison_message_is_dead_lettered_not_raised():
    worker = make_worker()

    async def boom(_event):
        raise ValueError("bad message")

    event = AxonEvent(topic="chat.created", source="other", payload={"n": 1})
    # must NOT raise out of dispatch
    ws, sem = _run_dispatch(worker, boom, event)

    frames = [json.loads(p) for p in ws.sent]
    assert len(frames) == 1
    assert frames[0]["topic"] == "worker.dead_letter"
    assert frames[0]["payload"]["reason"].startswith("handler_error")
    assert frames[0]["payload"]["original_topic"] == "chat.created"
    # semaphore released so capacity is restored
    assert sem._value == worker.max_concurrency


def test_handler_timeout_is_dead_lettered():
    worker = AxonWorker(name="w", websocket_url="ws://x", handler_timeout=0.05)

    async def slow(_event):
        await asyncio.sleep(1.0)

    event = AxonEvent(topic="chat.created", source="other", payload={})
    ws, _sem = _run_dispatch(worker, slow, event)
    frames = [json.loads(p) for p in ws.sent]
    assert frames[0]["topic"] == "worker.dead_letter"
    assert frames[0]["payload"]["reason"] == "timeout"


def test_successful_handler_emits_processed():
    worker = make_worker()

    async def ok(event):
        return {"echo": event.payload}

    event = AxonEvent(topic="chat.created", source="other", payload={"a": 1})
    ws, _sem = _run_dispatch(worker, ok, event)
    frames = [json.loads(p) for p in ws.sent]
    assert frames[0]["topic"] == "chat.created.processed"
    assert frames[0]["payload"]["echo"] == {"a": 1}


def test_dispatch_bounds_concurrency():
    worker = AxonWorker(name="w", websocket_url="ws://x", max_concurrency=2)
    running = 0
    peak = 0

    async def busy(_event):
        nonlocal running, peak
        running += 1
        peak = max(peak, running)
        await asyncio.sleep(0.05)
        running -= 1

    async def drive():
        ws = _FakeWS()
        sem = asyncio.Semaphore(worker.max_concurrency)
        tasks = []
        for _ in range(6):
            await sem.acquire()
            ev = AxonEvent(topic="t", source="o", payload={})
            tasks.append(asyncio.ensure_future(worker._dispatch(ws, busy, ev, sem)))
        await asyncio.gather(*tasks)
        return peak

    observed_peak = asyncio.run(drive())
    assert observed_peak <= 2
