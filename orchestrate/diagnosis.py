"""Why did a workflow fail? Pure classification of the failed nodes CUBE reports.

Evidence available from CUBE for a failed plugin instance (checked against the CUBE and
pman sources):

* ``summary.compute.return.job_logs``: the last 1800 characters of the job's logs. On
  Kubernetes, pman appends the container's termination reason (``OOMKilled``) to the logs
  when the job is killed. This is the signal for "not enough memory", and it is Kubernetes
  only: the Docker and Swarm managers keep the OOM signal in a status or message that CUBE
  never stores, so there a memory kill looks like an ordinary application error and
  memory is not raised.
* ``error_code``: CUBE-side failure codes, all about getting a job to run or collecting
  its results (``CODE13`` is "exceeded maximum execution time"). None of them means
  out-of-memory. Their meanings here come from CUBE's log messages; verify before relying
  on the infrastructure group.

Only the *kind* of evidence is kept (e.g. "OOMKilled"), never a log line: logs of
anonymisation jobs can contain patient data, and diagnoses end up in results files.
"""

from __future__ import annotations

import json
import re
from dataclasses import asdict, dataclass, fields
from enum import Enum
from typing import Optional



class Cause(str, Enum):
    OUT_OF_MEMORY = "OUT_OF_MEMORY"
    TIMEOUT = "TIMEOUT"                  # CUBE gave up waiting for the job (CODE13)
    INFRASTRUCTURE = "INFRASTRUCTURE"    # submit / transfer / status errors, not the plugin
    APPLICATION_ERROR = "APPLICATION_ERROR"  # the plugin ran and failed for another reason
    UNKNOWN = "UNKNOWN"


OOM_PATTERNS = [
    ("OOMKilled", re.compile(r"\bOOMKilled\b", re.I)),
    ("out of memory", re.compile(r"out of memory", re.I)),
    ("MemoryError", re.compile(r"\bMemoryError\b")),
    ("cannot allocate memory", re.compile(r"cannot allocate memory", re.I)),
    ("bad_alloc", re.compile(r"\bbad_alloc\b")),
    ("exit code 137", re.compile(r"exit(?:ed)?(?: with)?(?: status| code)?:? ?137\b", re.I)),
]
TIMEOUT_CODES = {"CODE13"}
INFRASTRUCTURE_CODES = {"CODE01", "CODE02", "CODE03", "CODE06", "CODE10", "CODE11",
                        "CODE14", "CODE18"}


@dataclass
class Diagnosis:
    cause: Cause
    node_id: Optional[int] = None
    node_title: str = ""
    memory_limit_mi: Optional[int] = None
    error_code: str = ""
    evidence: str = ""
    source: str = "inline"

    def to_dict(self) -> dict:
        d = asdict(self)
        d["cause"] = self.cause.value
        return d

    @classmethod
    def from_dict(cls, d: dict) -> "Diagnosis":
        known = {f.name for f in fields(cls)}
        data = {k: v for k, v in d.items() if k in known}
        data["cause"] = Cause(data["cause"])
        return cls(**data)


def job_return(instance: dict) -> dict:
    """``summary.compute.return`` of an instance, tolerating any missing level."""
    summary = instance.get("summary")
    if isinstance(summary, str):
        try:
            summary = json.loads(summary)
        except ValueError:
            return {}
    for key in ("compute", "return"):
        summary = summary.get(key) if isinstance(summary, dict) else None
    return summary if isinstance(summary, dict) else {}


def job_logs(instance: dict) -> str:
    return str(job_return(instance).get("job_logs") or "")


def oom_evidence(instance: dict) -> Optional[str]:
    haystack = job_logs(instance)
    for name, pattern in OOM_PATTERNS:
        if pattern.search(haystack):
            return f"{name} in job logs"
    return None


def _memory(instance: dict) -> Optional[int]:
    value = instance.get("memory_limit")
    return value if isinstance(value, int) else None


def classify(failed: list[dict]) -> Diagnosis:
    """Pick the root-cause node among a workflow's failed instances and explain it."""
    if not failed:
        return Diagnosis(Cause.UNKNOWN, evidence="no failed node details available")

    # Nodes that really failed outrank cancelled ones (cancellation is usually collateral);
    # among them the earliest is the likeliest root cause.
    ordered = sorted(failed, key=lambda i: (i.get("status") != "finishedWithError",
                                            int(i.get("id") or 0)))

    for inst in ordered:  # any node killed for memory wins: that is what we can act on
        evidence = oom_evidence(inst)
        if evidence and inst.get("status") == "finishedWithError":
            return Diagnosis(Cause.OUT_OF_MEMORY, _id(inst), inst.get("title", ""),
                             _memory(inst), inst.get("error_code", ""), evidence)

    root = ordered[0]
    base = dict(node_id=_id(root), node_title=root.get("title", ""),
                memory_limit_mi=_memory(root), error_code=root.get("error_code", "") or "")
    code = base["error_code"]
    if code in TIMEOUT_CODES:
        return Diagnosis(Cause.TIMEOUT, evidence=f"error code {code}", **base)
    if code in INFRASTRUCTURE_CODES:
        return Diagnosis(Cause.INFRASTRUCTURE, evidence=f"error code {code}", **base)
    if root.get("status") == "finishedWithError":
        return Diagnosis(Cause.APPLICATION_ERROR,
                         evidence="plugin ended with an error and no memory signal", **base)
    return Diagnosis(Cause.UNKNOWN, evidence=f"node ended {root.get('status')!r}", **base)


def _id(instance: dict) -> Optional[int]:
    try:
        return int(instance.get("id"))
    except (TypeError, ValueError):
        return None
