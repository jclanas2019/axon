"""Audit worker — an ungrouped subscriber that sees *every* event and logs it.

Because it joins no consumer group, it receives a copy of everything (requests,
triage results, dead-letters), unlike the load-balanced triage group. In a real
system this would write to an audit store; here it just logs.
"""

from __future__ import annotations

import logging

from axon_worker import AxonEvent, AxonWorker, Settings

log = logging.getLogger("support.audit")

worker = AxonWorker.from_settings(Settings.from_env())


@worker.handler("*")
async def audit(event: AxonEvent) -> None:
    log.info("AUDIT topic=%s source=%s payload=%s", event.topic, event.source, event.payload)
    return None  # returning None emits nothing
