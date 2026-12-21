"""Per-job records and the run manifest (``run_state.json``).

The manifest is the plugin's memory. Containers are ephemeral, so it is written into the
plugin's *output directory*; a follow-up run added as a child of this node receives it as
input and can skip work that already succeeded (see ``cache.py``).
"""

from __future__ import annotations

import csv
import json
import os
import threading
import time
from dataclasses import asdict, dataclass, field, fields
from datetime import datetime, timezone
from enum import Enum
from pathlib import Path
from typing import Iterable, Optional

from loguru import logger


class JobStatus(str, Enum):
    PENDING = "PENDING"
    RUNNING = "RUNNING"
    SUCCEEDED = "SUCCEEDED"
    CACHED = "CACHED"        # reused a previous successful run, nothing submitted
    FAILED = "FAILED"
    TIMED_OUT = "TIMED_OUT"  # still running when we stopped waiting; NOT resubmitted
    NOT_RUN = "NOT_RUN"      # never started (e.g. --failFast tripped)


OK_STATUSES = {JobStatus.SUCCEEDED, JobStatus.CACHED}


def utcnow() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


@dataclass
class JobRecord:
    key: str
    index: int = -1
    label: str = ""
    status: JobStatus = JobStatus.PENDING
    workflow_id: Optional[int] = None
    leaf_node_id: Optional[int] = None
    expected_jobs: Optional[int] = None
    attempts: int = 0
    error_class: str = ""
    message: str = ""
    resources: dict = field(default_factory=dict)  # piping title -> MiB to start from
    updated_at: str = ""

    def to_dict(self) -> dict:
        d = asdict(self)
        d["status"] = self.status.value
        return d

    @classmethod
    def from_dict(cls, d: dict) -> "JobRecord":
        known = {f.name for f in fields(cls)}
        data = {k: v for k, v in d.items() if k in known}
        data["status"] = JobStatus(data.get("status", "PENDING"))
        return cls(**data)


class RunState:
    """Thread-safe store of job records with throttled, atomic persistence."""

    def __init__(self, path: Optional[Path] = None,
                 records: Optional[dict[str, JobRecord]] = None,
                 save_interval: float = 2.0):
        self.path = path
        self._records: dict[str, JobRecord] = dict(records or {})
        self._lock = threading.RLock()
        self._save_interval = save_interval
        self._last_save = 0.0

    def get(self, key: str) -> Optional[JobRecord]:
        with self._lock:
            return self._records.get(key)

    def update(self, record: JobRecord) -> None:
        """Store a copy of ``record``. The file is rewritten at most every few seconds,
        except when a workflow id is recorded: that is written at once, since a process
        killed before the next write would otherwise lose track of a running workflow."""
        with self._lock:
            record.updated_at = utcnow()
            old = self._records.get(record.key)
            self._records[record.key] = JobRecord.from_dict(record.to_dict())  # private copy
            new_workflow = (record.workflow_id is not None
                            and (old is None or old.workflow_id != record.workflow_id))
            if new_workflow or time.monotonic() - self._last_save >= self._save_interval:
                self._save_locked()

    def snapshot(self) -> dict[str, JobRecord]:
        with self._lock:
            return dict(self._records)

    def flush(self) -> None:
        with self._lock:
            self._save_locked()

    def _save_locked(self) -> None:
        self._last_save = time.monotonic()
        if self.path is None:
            return
        self.path.parent.mkdir(parents=True, exist_ok=True)
        tmp = self.path.with_name(self.path.name + ".tmp")
        payload = {"version": 1,
                   "records": [r.to_dict() for r in self._records.values()]}
        tmp.write_text(json.dumps(payload, indent=1))
        os.replace(tmp, self.path)  # atomic: readers never see a half-written file


def load_records(path: Path) -> dict[str, JobRecord]:
    """Read a manifest. A corrupt file is ignored (worst case: work is redone)."""
    try:
        payload = json.loads(path.read_text())
        return {r["key"]: JobRecord.from_dict(r) for r in payload.get("records", [])}
    except (OSError, ValueError, KeyError, TypeError) as ex:
        logger.warning(f"ignoring unreadable manifest {path}: {ex}")
        return {}


RESULT_COLUMNS = ["index", "key", "label", "status", "workflow_id", "leaf_node_id",
                  "attempts", "error_class", "message", "memory_mi", "updated_at"]


def write_results_csv(path: Path, records: Iterable[JobRecord]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", newline="", encoding="utf-8") as fh:
        writer = csv.DictWriter(fh, fieldnames=RESULT_COLUMNS, extrasaction="ignore")
        writer.writeheader()
        for rec in sorted(records, key=lambda r: r.index):
            row = rec.to_dict()
            row["memory_mi"] = json.dumps(rec.resources, sort_keys=True) if rec.resources else ""
            writer.writerow(row)
