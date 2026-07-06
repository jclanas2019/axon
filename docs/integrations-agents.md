# Agent integrations — LangChain, LangGraph, DeepAgents

Run agents built with any of these frameworks as Axon worker handlers. They all
implement the same `Runnable` interface (`ainvoke`), so **one adapter covers all
three** — LangGraph compiles to a `Runnable`, and `deepagents.create_deep_agent`
returns a LangGraph graph, which is also a `Runnable`.

The adapter (`axon_worker.integrations.agents`) imports **none** of these
frameworks — it depends only on the `ainvoke` interface, so the core SDK stays
dependency-free. Install just the extra you use:

```bash
pip install "axon-worker[langgraph]"    # LangGraph
pip install "axon-worker[deepagents]"   # DeepAgents
pip install "axon-worker[langchain]"    # a plain LangChain Runnable
```

## Wiring an agent to a topic

```python
from axon_worker import AxonWorker, Settings
from axon_worker.integrations.agents import register_agent
from langgraph.prebuilt import create_react_agent
from langgraph.checkpoint.memory import MemorySaver

agent = create_react_agent(model, tools, checkpointer=MemorySaver())  # a Runnable

worker = AxonWorker.from_settings(Settings.from_env(), name="agent")
register_agent(worker, "chat.message.created", agent)
```

Publishing `chat.message.created` with `{"text": "..."}` runs the agent and
emits its reply as `chat.message.created.processed`. DeepAgents is identical —
pass `create_deep_agent(...)` instead of `create_react_agent(...)`.

## How the mapping works

- **Event → agent input.** By default the payload's `text` (or `input` /
  `message`) becomes a user message: `{"messages": [{"role": "user", "content":
  ...}]}` — the LangGraph/DeepAgents convention. If the payload already has a
  `messages` list, it's passed through. Override with `to_input=`.
- **Agent output → emitted dict.** The last message's `.content` becomes
  `reply`, with the full state under `state`. Non-message outputs are wrapped as
  `result`. Override with `from_output=`.
- **Memory per conversation.** The caller's identity (`event.source`) is passed
  as `configurable.thread_id`, so a checkpointer-backed agent keeps separate
  memory per conversation. Change the key with `thread_key=`, or disable with
  `with_config=False`.

```python
from axon_worker.integrations.agents import agent_handler

handler = agent_handler(
    agent,
    to_input=lambda e: {"messages": [{"role": "user", "content": e.payload["q"]}]},
    from_output=lambda out: {"answer": out["messages"][-1].content},
    thread_key=lambda e: e.payload.get("conversation_id"),
)
worker.handler("support.question")(handler)
```

## Scaling agents

Agents are exactly where the scaling features pay off. Give the worker a
consumer group so replicas share load (each request handled by one agent
replica), and run several — or manage them with `WorkerPool` + `Autoscaler`:

```bash
AXON_WORKER_GROUP=agents axon-worker --app app:worker   # start N of these
```

Per-message isolation and the dead-letter topic mean a failed or timed-out agent
run doesn't drop the connection — it goes to `worker.dead_letter` and the next
message proceeds. See [scaling.md](scaling.md).

## Notes

- The adapter uses `ainvoke` (single response). Token-level streaming
  (`astream`) back over Axon would emit incremental events; that's a natural
  extension but not built yet.
- Because the adapter is structurally typed, it also works with any custom
  object exposing `async def ainvoke(self, input, config=None)` — useful for
  tests (no framework needed) and for your own runnables.
