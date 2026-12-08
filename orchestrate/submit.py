"""Idempotent workflow submission.

Why this exists: scheduling a workflow is a POST. If it times out, the server may or may
not have created the workflow. Blindly re-POSTing can start the same (expensive) PACS
retrieval twice; giving up loses a row that may actually be running.

Approach: snapshot the workflows that already exist for (pipeline, anchor) *before*
posting. After a transient failure, list again; anything new must have come from our
timed-out POST, so we adopt it instead of posting again. This is only sound if no other
POST for the same (pipeline, anchor) is in flight from this plugin, so submissions are
serialised with a lock. Monitoring stays fully parallel; only the (fast) POST is serial.
"""

from __future__ import annotations

import threading
import time
from typing import Callable

from loguru import logger

from .cube_client import PipelineDef
from .errors import TransientError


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
        self._lock = threading.Lock()

    def submit(self, pipeline: PipelineDef, previous_id: int, nodes_info: list) -> int:
        with self._lock:
            known = self._client.list_workflow_ids(pipeline.id, previous_id)
            last: Exception | None = None
            for attempt in range(1, self._max_attempts + 1):
                try:
                    return self._client.post_workflow(pipeline.id, previous_id, nodes_info)
                except TransientError as ex:
                    last = ex
                    logger.warning(f"submit attempt {attempt}/{self._max_attempts} failed: {ex}")
                    adopted = self._adopt(pipeline.id, previous_id, known)
                    if adopted is not None:
                        return adopted
                    if attempt < self._max_attempts:
                        self._sleep(self._backoff(attempt))
            raise TransientError(
                f"could not schedule workflow after {self._max_attempts} attempts: {last}"
            ) from last

    def _adopt(self, pipeline_id: int, previous_id: int, known: set[int]):
        """Return the id of a workflow our failed POST created server-side, if any.

        If listing itself fails the exception propagates: re-POSTing without knowing
        whether the first attempt landed is exactly the duplicate we are avoiding.
        """
        new = self._client.list_workflow_ids(pipeline_id, previous_id) - known
        if not new:
            return None
        if len(new) > 1:
            logger.warning(f"{len(new)} new workflows appeared during one submit; "
                           f"adopting the oldest ({min(new)}), others: {sorted(new - {min(new)})}")
        adopted = min(new)
        logger.warning(f"POST reported failure but workflow {adopted} exists; adopting it")
        return adopted
