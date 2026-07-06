"""Example: expose a LangGraph / DeepAgents / LangChain agent as an Axon worker.

Install an extra first, e.g.:
    pip install -e "../../workers-python[langgraph]"     # LangGraph
    pip install -e "../../workers-python[deepagents]"    # DeepAgents
    pip install -e "../../workers-python[langchain]"     # a plain LangChain Runnable

Then run against a gateway:
    AXON_AUTH_TOKEN=devsecret AXON_WS_URL=ws://127.0.0.1:8080/ws \
      AXON_WORKER_GROUP=agents axon-worker --app app:worker

Publishing a `chat.message.created` event with a `text` payload runs the agent
and returns its reply as `chat.message.created.processed`.
"""

from __future__ import annotations

from axon_worker import AxonWorker, Settings
from axon_worker.integrations.agents import register_agent


def build_agent() -> object:
    """Return any LangChain ``Runnable``. Swap in your framework of choice."""
    # --- LangGraph (prebuilt ReAct agent) -------------------------------------
    # from langchain.chat_models import init_chat_model
    # from langgraph.prebuilt import create_react_agent
    # from langgraph.checkpoint.memory import MemorySaver
    # model = init_chat_model("anthropic:claude-sonnet-4-5")
    # return create_react_agent(model, tools=[], checkpointer=MemorySaver())

    # --- DeepAgents -----------------------------------------------------------
    # from deepagents import create_deep_agent
    # return create_deep_agent(tools=[], instructions="You are a helpful agent.")

    # --- Plain LangChain Runnable ---------------------------------------------
    # from langchain_core.runnables import RunnableLambda
    # from langchain_core.messages import AIMessage
    # return RunnableLambda(
    #     lambda s: {"messages": [*s["messages"], AIMessage(content="hello")]}
    # )
    raise NotImplementedError("Uncomment one agent above and install its extra.")


worker = AxonWorker.from_settings(Settings.from_env(), name="agent-worker")

# One line wires the agent to a topic. The event payload maps to the agent's
# input, and the agent's reply is emitted as `{topic}.processed`. A per-caller
# thread id (event.source) is passed as configurable.thread_id, so a
# checkpointer-backed agent keeps memory per conversation.
register_agent(worker, "chat.message.created", build_agent())
