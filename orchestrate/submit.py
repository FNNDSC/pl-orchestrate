"""Idempotent workflow submission.

Why this exists: scheduling a workflow is a POST. If it times out, the server may or may
not have created the workflow. Blindly re-POSTing can start the same (expensive) PACS
retrieval twice; giving up loses a row that may actually be running.

Approach: the first node of every workflow gets a title that names its CSV row and attempt
(``<piping title> [orch-<row key>.a<attempt>]``). Before a POST is repeated, the submitter
searches for plugin instances under its own anchor with exactly that title. If one exists,
the timed-out POST did land and its workflow is adopted instead of posting again.

The search is by title, under our anchor, so a workflow made by another user, another feed
or another row can never be mistaken for ours. Nothing has to be serialised.

The search is repeated right before each new POST, after the backoff, not only straight
after the failure: a gateway that timed out can still create the workflow a few seconds
later. A POST that lands later than the last search can still leave a duplicate; the
window is the time between that search and the POST.
"""

from __future__ import annotations

import time
from typing import Callable

from loguru import logger

from .cube_client import PipelineDef
from .errors import TransientError
from .pipelines import tag_first_node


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

    def submit(self, pipeline: PipelineDef, previous_id: int, nodes_info: list,
               key: str, attempt: int) -> int:
        """Schedule one workflow for CSV row ``key``; ``attempt`` is 1 for the row's first
        workflow and grows with every workflow submitted for it, in any run."""
        nodes, title = tag_first_node(nodes_info, pipeline.pipings, key, attempt)
        last: Exception | None = None
        for post in range(1, self._max_attempts + 1):
            if post > 1:
                self._sleep(self._backoff(post - 1))
                adopted = self._adopt(previous_id, title)   # it may have landed meanwhile
                if adopted is not None:
                    return adopted
            try:
                return self._client.post_workflow(pipeline.id, previous_id, nodes, title)
            except TransientError as ex:
                last = ex
                logger.warning(f"submit attempt {post}/{self._max_attempts} failed: {ex}")
        adopted = self._adopt(previous_id, title)
        if adopted is not None:
            return adopted
        raise TransientError(
            f"could not schedule workflow after {self._max_attempts} attempts: {last}"
        ) from last

    def _adopt(self, previous_id: int, title: str):
        """Return the id of the workflow a failed POST created server-side, if any.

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
