"""Triage worker — classifies incoming support messages and suggests a reply.

Run several replicas in the ``triage`` consumer group (set ``AXON_WORKER_GROUP``)
and each message is handled by exactly one of them (shared load). This is where
the "intelligence" lives; the classifier here is deterministic so the example
runs offline, but the commented block shows how to drop in a real LLM/agent.
"""

from __future__ import annotations

from typing import Any

from axon_worker import AxonEvent, AxonWorker, Settings

worker = AxonWorker.from_settings(Settings.from_env())

# keyword -> (category, priority). First match wins; order matters.
_RULES: list[tuple[tuple[str, ...], str, str]] = [
    (("refund", "charged", "charge", "payment", "invoice", "billing"), "billing", "high"),
    (("error", "crash", "broken", "bug", "down", "500", "fails"), "bug", "high"),
    (("password", "login", "sign in", "locked", "access"), "account", "medium"),
    (("how do i", "how to", "where is", "can i"), "how-to", "low"),
    (("cancel", "unsubscribe", "delete my account"), "retention", "high"),
]

_REPLIES = {
    "billing": "Thanks for flagging this. I've pulled up your billing history and a specialist will confirm any adjustment shortly.",
    "bug": "Sorry about that — I've logged the issue with priority. Could you share what you were doing right before it happened?",
    "account": "I can help you regain access. For security I'll send a verification step to the email on file.",
    "how-to": "Happy to help! Here's a quick walkthrough, and I've linked the full guide.",
    "retention": "I understand — before you go, I'd like to make this right. A retention specialist will reach out with options.",
    "general": "Thanks for reaching out! I've routed your message to the right team and someone will follow up.",
}


def classify(text: str) -> tuple[str, str]:
    lowered = text.lower()
    for keywords, category, priority in _RULES:
        if any(k in lowered for k in keywords):
            return category, priority
    return "general", "low"


@worker.handler("support.message.created")
async def triage(event: AxonEvent) -> dict[str, Any]:
    text = str(event.payload.get("text", "")).strip()
    if not text:
        # Raising sends the message to the dead-letter topic without dropping
        # the connection — see the auditor logs for `worker.dead_letter`.
        raise ValueError("empty support message")

    category, priority = classify(text)

    # --- swap in a real agent here (needs axon-worker[langgraph] + a model) ----
    # from axon_worker.integrations.agents import agent_handler
    # return await agent_handler(my_langgraph_agent)(event)

    return {
        "category": category,
        "priority": priority,
        "suggested_reply": _REPLIES[category],
        "handled_by": worker.name,
        "customer": event.source,
        "text": text,
        # pass-through metadata so a dashboard can show the tenant / correlate
        "org": event.payload.get("org"),
        "ref": event.payload.get("ref"),
    }
