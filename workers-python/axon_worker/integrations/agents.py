"""Run LangChain / LangGraph / DeepAgents agents as Axon worker handlers.

All three frameworks expose the same ``Runnable`` interface — ``ainvoke`` (and
``astream``): LangGraph compiles to a ``Runnable``, and
``deepagents.create_deep_agent(...)`` returns a LangGraph graph, which is also a
``Runnable``. So a single structurally-typed adapter covers all three, and this
module imports **none** of them — it depends only on the ``ainvoke`` protocol,
so the core SDK stays free of those heavy dependencies. Install whichever you
use as an extra, e.g. ``pip install "axon-worker[langgraph]"``.

Typical use::

    from axon_worker import AxonWorker, Settings
    from axon_worker.integrations.agents import register_agent
    from langgraph.prebuilt import create_react_agent

    agent = create_react_agent(model, tools)          # a Runnable
    worker = AxonWorker.from_settings(Settings.from_env(), name="agent")
    register_agent(worker, "chat.message.created", agent)

An incoming event's payload is mapped to the agent's input, the agent runs, and
its output is mapped back to the dict emitted as ``{topic}.processed``. Both
mappings are overridable; a per-event thread id (default: ``event.source``) is
passed as ``configurable.thread_id`` so checkpointer-backed agents keep memory
per conversation.
"""

from __future__ import annotations

from collections.abc import Callable, Mapping, Sequence
from typing import Any, Protocol, runtime_checkable

from ..runtime import AxonEvent, AxonWorker, Handler


@runtime_checkable
class Runnable(Protocol):
    """The slice of the LangChain ``Runnable`` interface this adapter needs."""

    async def ainvoke(self, input: Any, config: Any = None) -> Any: ...


InputMapper = Callable[[AxonEvent], Any]
OutputMapper = Callable[[Any], "dict[str, Any]"]
ThreadKey = Callable[[AxonEvent], "str | None"]


def _default_to_input(event: AxonEvent, input_key: str) -> dict[str, Any]:
    payload = event.payload
    if input_key in payload:
        return {input_key: payload[input_key]}
    text = payload.get("text") or payload.get("input") or payload.get("message")
    if text is None:
        text = payload  # hand the whole payload to the agent as content
    return {input_key: [{"role": "user", "content": text}]}


def _message_content(message: Any) -> Any:
    content = getattr(message, "content", None)
    if content is not None:
        return content
    if isinstance(message, Mapping) and "content" in message:
        return message["content"]
    if isinstance(message, (list, tuple)) and len(message) == 2:
        return message[1]
    return str(message)


def _jsonable(value: Any) -> Any:
    content = getattr(value, "content", None)
    role = getattr(value, "type", None) or getattr(value, "role", None)
    if content is not None and role is not None:  # a chat-message object
        return {"role": role, "content": content}
    if isinstance(value, Mapping):
        return {str(k): _jsonable(v) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [_jsonable(v) for v in value]
    if isinstance(value, (str, int, float, bool)) or value is None:
        return value
    return str(value)


def _default_from_output(output: Any, output_key: str) -> dict[str, Any]:
    if isinstance(output, Mapping):
        seq = output.get(output_key)
        if isinstance(seq, Sequence) and not isinstance(seq, (str, bytes)) and seq:
            return {"reply": _message_content(seq[-1]), "state": _jsonable(dict(output))}
        return {"result": _jsonable(dict(output))}
    if getattr(output, "content", None) is not None:
        return {"reply": _message_content(output)}
    return {"result": _jsonable(output)}


def _default_thread(event: AxonEvent) -> str | None:
    return event.source or None


def agent_handler(
    runnable: Runnable,
    *,
    input_key: str = "messages",
    output_key: str = "messages",
    to_input: InputMapper | None = None,
    from_output: OutputMapper | None = None,
    thread_key: ThreadKey | None = None,
    with_config: bool = True,
) -> Handler:
    """Wrap a ``Runnable`` (LangChain/LangGraph/DeepAgents) as an Axon handler.

    :param input_key: state key the payload is placed under (default
        ``"messages"``, the LangGraph/DeepAgents convention).
    :param output_key: state key the reply is read from.
    :param to_input: override the event → agent-input mapping entirely.
    :param from_output: override the agent-output → emitted-dict mapping.
    :param thread_key: derive the checkpointer thread id from the event
        (default: ``event.source``). Return ``None`` to omit it.
    :param with_config: pass ``configurable.thread_id`` to the agent.
    """
    to_in = to_input or (lambda event: _default_to_input(event, input_key))
    from_out = from_output or (lambda output: _default_from_output(output, output_key))
    thread = thread_key if thread_key is not None else _default_thread

    async def handler(event: AxonEvent) -> dict[str, Any]:
        agent_input = to_in(event)
        config: dict[str, Any] | None = None
        if with_config:
            thread_id = thread(event)
            if thread_id is not None:
                config = {"configurable": {"thread_id": thread_id}}
        result = await runnable.ainvoke(agent_input, config)
        return from_out(result)

    return handler


def register_agent(
    worker: AxonWorker,
    topic: str,
    runnable: Runnable,
    **kwargs: Any,
) -> Handler:
    """Build an :func:`agent_handler` and register it on ``worker`` for ``topic``.

    Returns the handler. Extra keyword arguments are forwarded to
    :func:`agent_handler`.
    """
    handler = agent_handler(runnable, **kwargs)
    worker.handler(topic)(handler)
    return handler
