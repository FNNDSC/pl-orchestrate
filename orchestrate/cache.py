"""What to do about a CSV row an earlier run already submitted.

The answer is read from CUBE, not from files carried between runs. Every workflow this plugin
submits has a first node titled ``<piping title> [orch-<row key>.a<attempt>]``, so the
attempts that exist for a row can be listed under the data node the plugin is attached to.
That is also what makes a re-run possible after a failure: CUBE cancels every child of a
node that finished with an error, so a re-run cannot be a child of the failed run; it is a
new orchestrate node on the same data node, and finds the earlier work here.

For the newest attempt of a row, CUBE is asked how the workflow stands now:

* finished and intact -> ``reuse``: nothing to run (also if the earlier run had stopped waiting);
* still running       -> ``resume``: keep waiting for that workflow, since a second one would
  repeat the PACS retrieve and write results into the same feed;
* failed, cancelled, partly deleted or gone -> ``run``: the next attempt, which starts from the
  memory the failed workflow's nodes had.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Optional

from loguru import logger

from .errors import NotFoundError

WORK_DIR_NAME = "_orchestrate"
MANIFEST_NAME = "run_state.json"


@dataclass
class CacheDecision:
    action: str                          # "reuse" | "resume" | "run"
    last_attempt: int = 0                # the row's newest attempt number so far (0: none)
    workflow_id: Optional[int] = None    # the workflow to reuse or resume
    failed_workflow_id: Optional[int] = None   # the earlier workflow that failed, for "run"


class ResultCache:
    def __init__(self, client, previous_id: int, enabled: bool = True):
        self._client = client
        self._previous_id = previous_id
        self.enabled = enabled

    def check(self, key: str, expected_jobs: int) -> CacheDecision:
        """Decide for one row. A transient error while reading propagates: resubmitting a
        workflow that may be fine because of a network blip would be worse than failing the
        row as retryable."""
        attempts = self._client.find_row_workflows(self._previous_id, key)
        if not attempts:
            return CacheDecision("run")
        last = max(attempts)
        wid = attempts[last]
        if not self.enabled:   # --forceRerun: new attempt, whatever is there (numbers stay unique)
            return CacheDecision("run", last_attempt=last)
        try:
            counters = self._client.get_workflow_counters(wid)
        except NotFoundError:
            logger.info(f"{key}: workflow {wid} no longer exists; running again")
            return CacheDecision("run", last_attempt=last)
        if counters.failed:
            logger.info(f"{key}: workflow {wid} failed; running again")
            return CacheDecision("run", last_attempt=last, failed_workflow_id=wid)
        if counters.total < expected_jobs:
            logger.info(f"{key}: workflow {wid} lost nodes; running again")
            return CacheDecision("run", last_attempt=last)
        if counters.finished >= expected_jobs:
            return CacheDecision("reuse", last_attempt=last, workflow_id=wid)
        return CacheDecision("resume", last_attempt=last, workflow_id=wid)
