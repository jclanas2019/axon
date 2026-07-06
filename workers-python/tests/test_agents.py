"""Tests for the LangChain/LangGraph/DeepAgents adapter.

Uses a fake ``Runnable`` (anything with ``ainvoke``) so the suite needs none of
the agent frameworks installed — exactly the structural typing the adapter
relies on.
"""

from __future__ import annotations

import asyncio
from typing import Any

from axon_worker import AxonEvent, AxonWorker
from axon_worker.integrations.agents import agent_handler, register_agent


class FakeMessage:
    """Mimics a LangChain message object (has ``.type`` and ``.content``)."""

    def __init__(self, type: str, content: str) -> None:
        self.type = type
        self.content = content


class FakeGraph:
    """Mimics a compiled LangGraph / DeepAgents graph: returns a ``messages`` state."""

    def __init__(self) -> None:
        self.calls: list[tuple[Any, Any]] = []

    async def ainvoke(self, input: Any, config: Any = None) -> dict[str, Any]:
        self.calls.append((input, config))
        text = input["messages"][-1]["content"]
        reply = FakeMessage("ai", f"echo: {text}")
        return {"messages": [*input["messages"], reply]}


def _event(topic: str = "chat.message.created", **payload: Any) -> AxonEvent:
    return AxonEvent(topic=topic, source="alice", payload=payload)


def test_maps_payload_to_messages_and_extracts_reply():
    async def body() -> None:
        agent = FakeGraph()
        handler = agent_handler(agent)
        out = await handler(_event(text="hi"))
        assert out["reply"] == "echo: hi"
        # payload text became a user message
        sent_input, _ = agent.calls[0]
        assert sent_input["messages"][-1] == {"role": "user", "content": "hi"}

    asyncio.run(body())


def test_thread_id_defaults_to_event_source():
    async def body() -> None:
        agent = FakeGraph()
        handler = agent_handler(agent)
        await handler(_event(text="hi"))
        _, config = agent.calls[0]
        assert config == {"configurable": {"thread_id": "alice"}}

    asyncio.run(body())


def test_passthrough_when_messages_already_present():
    async def body() -> None:
        agent = FakeGraph()
        handler = agent_handler(agent)
        msgs = [{"role": "user", "content": "prebuilt"}]
        await handler(_event(messages=msgs))
        sent_input, _ = agent.calls[0]
        assert sent_input["messages"] == msgs

    asyncio.run(body())


def test_custom_mappers_and_no_config():
    async def body() -> None:
        agent = FakeGraph()
        handler = agent_handler(
            agent,
            to_input=lambda e: {"messages": [{"role": "user", "content": e.payload["q"]}]},
            from_output=lambda o: {"answer": o["messages"][-1].content},
            with_config=False,
        )
        out = await handler(_event(q="ping"))
        assert out == {"answer": "echo: ping"}
        _, config = agent.calls[0]
        assert config is None

    asyncio.run(body())


def test_plain_value_output_is_wrapped():
    async def body() -> None:
        class StringRunnable:
            async def ainvoke(self, input: Any, config: Any = None) -> str:
                return "just text"

        out = await agent_handler(StringRunnable())(_event(text="x"))
        assert out == {"result": "just text"}

    asyncio.run(body())


def test_register_agent_wires_the_worker():
    async def body() -> None:
        worker = AxonWorker(name="agent", websocket_url="ws://x/ws")
        register_agent(worker, "chat.message.created", FakeGraph())
        handler = worker._handlers["chat.message.created"]
        out = await handler(_event(text="wired"))
        assert out["reply"] == "echo: wired"

    asyncio.run(body())
