"""Idempotent workflow submission.

Why this exists: scheduling a workflow is a POST. If it times out, the server may or may
not have created the workflow. Blindly re-POSTing can start the same (expensive) PACS
retrieval twice; giving up loses a row that may actually be running.

Approach: every submission gives the first node of its workflow an instance title that is
unique to it (``<piping title> [orch-1a2b3c4d]``). After a transient failure the submitter
searches for plugin instances under its own anchor with exactly that title. If one exists,
the timed-out POST did land and its workflow is adopted instead of posting again.

The search is by title, under our anchor, so a workflow made by another user, another
feed or another run of this plugin can never be mistaken for ours. Nothing has to be
serialised: submissions for different rows are independent.
"""

from __future__ import annotations

import time
from typing import Callable

from loguru import logger

from .cube_client import PipelineDef
from .errors import TransientError
from .pipelines import new_tag, tag_first_node


def exponential_backoff(base: float, cap: float, jitter: Callable[[float], float]):
    def backoff(attempt: int) -> float:
        return jitter(min(cap, base * (2 ** (attempt - 1))))
    return backoff


class WorkflowSubmitter:
    def __init__(self, client, max_attempts: int = 4, backoff=lambda attempt: 0.0,
                 sleep: Callable[[float], None] = time.sleep):
        self._client = client
        self._max_attempts = max_attempts
        self._backoff = backoff
        self._sleep = sleep

    def submit(self, pipeline: PipelineDef, previous_id: int, nodes_info: list) -> int:
        tag = new_tag()
        nodes, title = tag_first_node(nodes_info, pipeline.pipings, tag)
        last: Exception | None = None
        for attempt in range(1, self._max_attempts + 1):
            try:
                return self._client.post_workflow(pipeline.id, previous_id, nodes, tag)
            except TransientError as ex:
                last = ex
                logger.warning(f"submit attempt {attempt}/{self._max_attempts} failed: {ex}")
                adopted = self._adopt(previous_id, title)
                if adopted is not None:
                    return adopted
                if attempt < self._max_attempts:
                    self._sleep(self._backoff(attempt))
        raise TransientError(
            f"could not schedule workflow after {self._max_attempts} attempts: {last}"
        ) from last

    def _adopt(self, previous_id: int, title: str):
        """Return the id of the workflow our failed POST created server-side, if any.

        If the search itself fails the exception propagates: re-POSTing without knowing
        whether the first attempt landed is exactly the duplicate we are avoiding.
        """
        found = self._client.find_workflow_ids(previous_id, title)
        if not found:
            return None
        adopted = min(found)
        if len(found) > 1:
            logger.warning(f"{len(found)} workflows carry the title {title!r}; "
                           f"adopting the oldest ({adopted}), others: {sorted(found - {adopted})}")
        logger.warning(f"POST reported failure but workflow {adopted} exists; adopting it")
        return adopted
