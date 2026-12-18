"""Result cache: skip jobs whose previous run still holds up.

Two layers:

1. In-process: ``CubeClient.get_pipeline_def`` memoises the pipeline definition, so it is
   fetched once per run instead of three GETs per CSV row.
2. Across runs: previous ``run_state.json`` manifests found in the input directory.
   A manifest entry is never trusted on its own: users can delete nodes in ChRIS and slow
   workflows finish after the plugin stopped waiting. The workflow is read, and a row is
   reused, resumed or run again according to what CUBE reports now (see ``check``).
"""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
from typing import Optional

from loguru import logger

from .errors import NotFoundError
from .state import JobRecord, JobStatus, load_records

WORK_DIR_NAME = "_orchestrate"
MANIFEST_NAME = "run_state.json"


def load_previous(inputdir: Path) -> dict[str, JobRecord]:
    """Merge every manifest under ``inputdir``; the newest record per key wins."""
    merged: dict[str, JobRecord] = {}
    for path in sorted(inputdir.glob(f"**/{WORK_DIR_NAME}/{MANIFEST_NAME}")):
        for key, rec in load_records(path).items():
            if key not in merged or rec.updated_at >= merged[key].updated_at:
                merged[key] = rec
    return merged


class ResultCache:
    def __init__(self, previous: dict[str, JobRecord], client, enabled: bool = True):
        self._previous = previous
        self._client = client
        self.enabled = enabled

    def previous(self, key: str) -> Optional[JobRecord]:
        """The earlier record for this row whatever its status (used to remember the memory
        a failed row needed), or None."""
        return self._previous.get(key)

    def check(self, key: str) -> "CacheDecision":
        """What to do about a row an earlier run already submitted.

        Whatever the earlier record says (succeeded, timed out, left running because the
        orchestrator was killed, failed after poll errors), the workflow it points to is
        read once and the answer comes from what CUBE reports now:

        * finished and intact  -> ``reuse``: nothing to run;
        * still running        -> ``resume``: keep waiting for that workflow (a second one
          would repeat the PACS retrieve and write into the same feed);
        * failed, cancelled, partly deleted or gone -> ``run``: submit again.

        A transient error while reading propagates: resubmitting a workflow that may be
        fine because of a network blip would be worse than failing the row as retryable.
        """
        if not self.enabled:
            return CacheDecision("run")
        rec = self._previous.get(key)
        if rec is None or rec.workflow_id is None:
            return CacheDecision("run")
        try:
            counters = self._client.get_workflow_counters(rec.workflow_id)
        except NotFoundError:
            logger.info(f"{key}: workflow {rec.workflow_id} no longer exists; running again")
            return CacheDecision("run")
        expected = rec.expected_jobs or 1
        if counters.failed or counters.total < expected:
            logger.info(f"{key}: workflow {rec.workflow_id} failed or lost nodes; running again")
            return CacheDecision("run")
        if counters.finished >= expected:
            return CacheDecision("reuse", rec)
        return CacheDecision("resume", rec)


@dataclass
class CacheDecision:
    action: str                      # "reuse" | "resume" | "run"
    record: Optional[JobRecord] = None


def as_cached(rec: JobRecord, index: int) -> JobRecord:
    """Copy a previous record into the current run, marked CACHED."""
    out = JobRecord.from_dict(rec.to_dict())
    out.index = index
    out.status = JobStatus.CACHED
    out.attempts = 0
    out.error_class = ""
    out.message = f"reused workflow {rec.workflow_id} from an earlier run"
    return out
