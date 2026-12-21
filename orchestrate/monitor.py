"""Workflow monitoring.

A plain, synchronous poll loop that the caller actually waits on. (pl-dyanon started its
monitor with ``asyncio.create_task`` inside ``asyncio.run``; the task is cancelled when
``asyncio.run`` returns, so it most likely never polled.)
"""

from __future__ import annotations

import time
from dataclasses import dataclass, field
from enum import Enum
from typing import Callable

from loguru import logger

from .errors import NotFoundError, OrchestrateError, TransientError
from .pipelines import base_title


class Outcome(str, Enum):
    SUCCEEDED = "SUCCEEDED"
    FAILED = "FAILED"
    NODES_DELETED = "NODES_DELETED"
    TIMED_OUT = "TIMED_OUT"


@dataclass
class WorkflowResult:
    outcome: Outcome
    detail: str = ""
    failed_instances: list[dict] = field(default_factory=list)


def describe_failures(instances: list[dict]) -> str:
    """One line per failed node. Job logs are deliberately left out (they can hold patient
    data); the diagnosis keeps only the kind of evidence."""
    if not instances:
        return "no failed node details available"
    parts = []
    for i in instances:
        name = base_title(i.get("title")) or i.get("plugin_name") or "?"
        bit = f"node {i.get('id', '?')} ({name}) {i.get('status', '')}"
        if i.get("error_code"):
            bit += f" [{i['error_code']}]"
        parts.append(bit)
    return "; ".join(parts)


def wait_for_workflow(client, workflow_id: int, expected_jobs: int, *,
                      poll_interval: float = 20.0, timeout: float = 6 * 3600,
                      max_poll_failures: int = 5,
                      sleep: Callable[[float], None] = time.sleep,
                      clock: Callable[[], float] = time.monotonic) -> WorkflowResult:
    deadline = clock() + timeout
    poll_failures = 0
    while True:
        try:
            counters = client.get_workflow_counters(workflow_id)
            poll_failures = 0
        except NotFoundError:
            return WorkflowResult(Outcome.NODES_DELETED, f"workflow {workflow_id} no longer exists")
        except TransientError as ex:
            poll_failures += 1
            logger.warning(f"poll of workflow {workflow_id} failed "
                           f"({poll_failures}/{max_poll_failures}): {ex}")
            if poll_failures >= max_poll_failures:
                raise
            sleep(poll_interval)
            continue

        if counters.failed:
            try:
                failed = client.get_failed_instances(workflow_id)
            except OrchestrateError as ex:
                logger.warning(f"could not fetch failed node details: {ex}")
                failed = []
            return WorkflowResult(Outcome.FAILED, describe_failures(failed), failed)
        if counters.finished >= expected_jobs:
            return WorkflowResult(Outcome.SUCCEEDED)
        if counters.total < expected_jobs:
            return WorkflowResult(
                Outcome.NODES_DELETED,
                f"only {counters.total} of {expected_jobs} nodes remain in workflow {workflow_id}")
        if clock() >= deadline:
            return WorkflowResult(
                Outcome.TIMED_OUT,
                f"workflow {workflow_id} still running after {timeout:.0f}s "
                f"({counters.finished}/{expected_jobs} finished); not resubmitting")
        sleep(poll_interval)
