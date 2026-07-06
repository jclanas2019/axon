from __future__ import annotations

import asyncio
import json
import logging
import uuid
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from typing import Any

import websockets
from pydantic import BaseModel, Field

from .settings import Settings
from .supervisor import RestartPolicy, supervise

log = logging.getLogger("axon.worker")

# websockets >= 14 renamed the connect header argument extra_headers ->
# additional_headers, and the connection type name varies across versions.
try:
    _WS_HEADER_KW = (
        "additional_headers"
        if int(websockets.__version__.split(".", 1)[0]) >= 14
        else "extra_headers"
    )
except (ValueError, AttributeError):  # pragma: no cover - defensive
    _WS_HEADER_KW = "extra_headers"

#: A websockets client connection (type name differs across versions).
WebSocket = Any


class AxonEvent(BaseModel):
    event_id: str = Field(default_factory=lambda: str(uuid.uuid4()))
    topic: str
    source: str
    payload: dict[str, Any] = Field(default_factory=dict)
    #: W3C traceparent for distributed tracing (propagated to responses)
    trace: str | None = None


# A handler receives an event and optionally returns a payload to emit back
# as a `{topic}.processed` event.
Handler = Callable[[AxonEvent], Awaitable[dict[str, Any] | None]]


@dataclass
class AxonWorker:
    name: str
    websocket_url: str
    restart_policy: RestartPolicy = field(default_factory=RestartPolicy)
    #: bearer token sent on connect when the runtime requires auth
    auth_token: str | None = None
    #: max handlers running concurrently on one connection
    max_concurrency: int = 16
    #: per-message handler deadline in seconds (None disables)
    handler_timeout: float | None = 30.0
    #: topic used to dead-letter failed/timed-out messages
    dead_letter_topic: str = "worker.dead_letter"
    #: consumer group; replicas sharing a group share the load (one member per
    #: event) instead of each processing every event. ``None`` = broadcast.
    group: str | None = None
    #: mesh subset / version label (e.g. "v1"); routed by weighted policy.
    subset: str | None = None
    #: seconds between ``worker.heartbeat`` emissions (presence). 0 disables.
    heartbeat_interval: float = 3.0
    _handlers: dict[str, Handler] = field(default_factory=dict, init=False)
    #: server-assigned id for this connection, learned from `session.welcome`
    session_id: str | None = field(default=None, init=False)
    _ws: Any = field(default=None, init=False)
    _send_lock: asyncio.Lock = field(default_factory=asyncio.Lock, init=False)

    def handler(self, topic: str) -> Callable[[Handler], Handler]:
        """Register a handler for a topic. Use ``"*"`` as a catch-all."""

        def decorator(fn: Handler) -> Handler:
            self._handlers[topic] = fn
            return fn

        return decorator

    async def serve_forever(self, shutdown: asyncio.Event | None = None) -> None:
        """Stay connected under supervision until ``shutdown`` is set.

        The connection is treated as a supervised child: transient network
        failures trigger a backoff-and-reconnect, and only a persistently
        flapping connection escalates.
        """
        shutdown = shutdown or asyncio.Event()

        async def connection(generation: int) -> None:
            await self._run_once(generation, shutdown)

        supervisor_task = asyncio.ensure_future(
            supervise(f"conn:{self.name}", connection, self.restart_policy)
        )
        stop_task = asyncio.ensure_future(shutdown.wait())

        done, pending = await asyncio.wait(
            {supervisor_task, stop_task}, return_when=asyncio.FIRST_COMPLETED
        )
        for task in pending:
            task.cancel()
        # Surface a supervisor escalation to the caller.
        if supervisor_task in done and not supervisor_task.cancelled():
            supervisor_task.result()

    async def _run_once(self, generation: int, shutdown: asyncio.Event) -> None:
        headers = {"Authorization": f"Bearer {self.auth_token}"} if self.auth_token else None
        conn_kwargs: dict[str, Any] = {_WS_HEADER_KW: headers} if headers else {}
        async with websockets.connect(self.websocket_url, **conn_kwargs) as ws:
            self._ws = ws
            try:
                log.info(
                    "[%s] connected to %s (gen %d)",
                    self.name,
                    self.websocket_url,
                    generation,
                )
                await self._send(
                    ws,
                    AxonEvent(
                        topic="worker.connected",
                        source=self.name,
                        payload={"worker": self.name},
                    ),
                )
                # Join our consumer group so replicas share load (queue group).
                if self.group is not None:
                    join: dict[str, Any] = {"topic": "sys.join_group", "group": self.group}
                    if self.subset is not None:
                        join["subset"] = self.subset
                    await ws.send(json.dumps(join))

                recv_task = asyncio.ensure_future(self._recv_loop(ws))
                stop_task = asyncio.ensure_future(shutdown.wait())
                hb_task = asyncio.ensure_future(self._heartbeat_loop(ws, shutdown))
                done, pending = await asyncio.wait(
                    {recv_task, stop_task}, return_when=asyncio.FIRST_COMPLETED
                )
                for task in pending:
                    task.cancel()
                hb_task.cancel()
                for task in (*pending, hb_task):
                    try:
                        await task
                    except (asyncio.CancelledError, Exception):  # noqa: BLE001
                        pass
                # Re-raise connection errors so the supervisor can restart us.
                if recv_task in done and not recv_task.cancelled():
                    recv_task.result()
            finally:
                self._ws = None

    async def _heartbeat_loop(self, ws: WebSocket, shutdown: asyncio.Event) -> None:
        """Emit ``worker.heartbeat`` so observers can track liveness/presence."""
        if self.heartbeat_interval <= 0:
            return
        payload = {"worker": self.name, "group": self.group}
        try:
            while not shutdown.is_set():
                await asyncio.sleep(self.heartbeat_interval)
                if shutdown.is_set():
                    break
                await self._send(
                    ws,
                    AxonEvent(topic="worker.heartbeat", source=self.name, payload=payload),
                )
        except Exception:  # noqa: BLE001 - connection dropping; recv loop restarts us
            return

    async def _recv_loop(self, ws: WebSocket) -> None:
        # Bound how many handlers run at once; isolate each so one bad message
        # cannot take down the connection or block the queue (head-of-line).
        semaphore = asyncio.Semaphore(self.max_concurrency)
        inflight: set[asyncio.Task] = set()

        async for raw in ws:
            event = self._parse_event(raw)
            if event is None:
                continue
            # Learn our own id so we can be linked/monitored.
            if event.topic == "session.welcome":
                self.session_id = event.payload.get("session_id")
            # Surface authorization denials centrally.
            if event.topic == "sys.denied":
                log.warning(
                    "[%s] operation denied by the gateway: %s", self.name, event.payload
                )
                continue
            # Defensive: never act on our own emissions echoed back.
            if event.source == self.name:
                continue

            handler = self._handlers.get(event.topic) or self._handlers.get("*")
            if handler is None:
                continue

            await semaphore.acquire()  # applies backpressure when saturated
            task = asyncio.ensure_future(self._dispatch(ws, handler, event, semaphore))
            inflight.add(task)
            task.add_done_callback(inflight.discard)

        # Drain in-flight handlers before the connection is considered closed.
        if inflight:
            await asyncio.gather(*inflight, return_exceptions=True)

    async def _dispatch(
        self,
        ws: WebSocket,
        handler: Handler,
        event: AxonEvent,
        semaphore: asyncio.Semaphore,
    ) -> None:
        """Run one handler in isolation: failures and timeouts are dead-lettered,
        never propagated up to kill the connection."""
        try:
            if self.handler_timeout is not None:
                result = await asyncio.wait_for(handler(event), timeout=self.handler_timeout)
            else:
                result = await handler(event)
        except asyncio.CancelledError:
            raise
        except asyncio.TimeoutError:
            log.error("[%s] handler timed out on %s", self.name, event.topic)
            await self._dead_letter(ws, event, "timeout")
            return
        except Exception as exc:
            log.exception("[%s] handler failed on %s", self.name, event.topic)
            await self._dead_letter(ws, event, f"handler_error: {exc}")
            return
        finally:
            semaphore.release()

        if result is not None:
            await self._send(
                ws,
                AxonEvent(
                    topic=f"{event.topic}.processed",
                    source=self.name,
                    payload=result,
                    trace=event.trace,
                ),
            )

    async def _dead_letter(
        self, ws: WebSocket, event: AxonEvent, reason: str
    ) -> None:
        try:
            await self._send(
                ws,
                AxonEvent(
                    topic=self.dead_letter_topic,
                    source=self.name,
                    trace=event.trace,
                    payload={
                        "reason": reason,
                        "original_topic": event.topic,
                        "original_event_id": event.event_id,
                        "payload": event.payload,
                    },
                ),
            )
        except Exception:
            log.exception("[%s] failed to dead-letter %s", self.name, event.event_id)

    async def _send(self, ws: WebSocket, event: AxonEvent) -> None:
        # Serialise writes: concurrent dispatch tasks may all try to send.
        async with self._send_lock:
            await ws.send(event.model_dump_json())

    # --- actor primitives over the wire (sys.* control frames) ---

    async def _control(self, topic: str, **fields: Any) -> None:
        if self._ws is None:
            raise RuntimeError("worker is not connected")
        await self._ws.send(json.dumps({"topic": topic, **fields}))

    async def monitor(self, target: str) -> None:
        """Watch ``target``; a ``session.down`` arrives when it exits."""
        await self._control("sys.monitor", target=target)

    async def demonitor(self, mon_ref: str) -> None:
        await self._control("sys.demonitor", ref=mon_ref)

    async def link(self, target: str) -> None:
        """Bidirectionally link to ``target`` (abnormal exits propagate)."""
        await self._control("sys.link", target=target)

    async def unlink(self, target: str) -> None:
        await self._control("sys.unlink", target=target)

    async def trap_exit(self, on: bool = True) -> None:
        """Receive linked exits as ``session.exit`` messages instead of dying."""
        await self._control("sys.trap_exit", on=on)

    def _parse_event(self, raw: str | bytes) -> AxonEvent | None:
        try:
            data = json.loads(raw)
            return AxonEvent(**data)
        except Exception as exc:  # intentionally broad at the runtime boundary
            log.warning("[%s] dropped malformed event: %s", self.name, exc)
            return None

    # Backwards-compatible alias for the previous public API.
    async def run(self) -> None:
        await self.serve_forever()

    @classmethod
    def from_settings(cls, settings: Settings, name: str | None = None) -> AxonWorker:
        """Build a worker from :class:`~axon_worker.settings.Settings`.

        Handlers are attached by the caller afterwards, e.g.::

            worker = AxonWorker.from_settings(Settings.from_env())

            @worker.handler("chat.message.created")
            async def on_chat(event): ...
        """
        return cls(
            name=name or settings.name,
            websocket_url=settings.websocket_url,
            auth_token=settings.auth_token,
            max_concurrency=settings.max_concurrency,
            handler_timeout=settings.handler_timeout,
            dead_letter_topic=settings.dead_letter_topic,
            group=settings.group,
            subset=settings.subset,
            heartbeat_interval=settings.heartbeat_interval,
        )
