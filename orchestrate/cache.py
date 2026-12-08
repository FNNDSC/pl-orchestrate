"""Result cache: skip jobs whose previous run still holds up.

Two layers:

1. In-process: ``CubeClient.get_pipeline_def`` memoises the pipeline definition, so it is
   fetched once per run instead of three GETs per CSV row.
2. Across runs: previous ``run_state.json`` manifests found in the input directory.
   A record is reused only if its workflow *still exists and is fully finished*; users
   can delete nodes in ChRIS, so a manifest entry alone is never trusted.
"""

from __future__ import annotations

from pathlib import Path
from typing import Optional

from loguru import logger

from .errors import NotFoundError
from .state import JobRecord, JobStatus, OK_STATUSES, load_records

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

    def lookup(self, key: str) -> Optional[JobRecord]:
        """Return a reusable previous record, or None.

        A transient error while verifying propagates: re-running a finished (and
        expensive) workflow because of a network blip would be worse than failing the job
        as retryable.
        """
        if not self.enabled:
            return None
        rec = self._previous.get(key)
        if rec is None or rec.status not in OK_STATUSES or rec.workflow_id is None:
            return None
        try:
            counters = self._client.get_workflow_counters(rec.workflow_id)
        except NotFoundError:
            logger.info(f"cache miss for {key}: workflow {rec.workflow_id} no longer exists")
            return None
        expected = rec.expected_jobs or 1
        if counters.failed or counters.finished < expected or counters.total < expected:
            logger.info(f"cache miss for {key}: workflow {rec.workflow_id} is not intact")
            return None
        return rec


def as_cached(rec: JobRecord, index: int) -> JobRecord:
    """Copy a previous record into the current run, marked CACHED."""
    out = JobRecord.from_dict(rec.to_dict())
    out.index = index
    out.status = JobStatus.CACHED
    out.attempts = 0
    out.error_class = ""
    out.message = f"reused workflow {rec.workflow_id} from an earlier run"
    return out
