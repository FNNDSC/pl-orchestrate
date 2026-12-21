"""The orchestration loop: run -> monitor -> diagnose -> recover -> record.

Per-job life cycle::

    earlier attempt in CUBE? finished --> CACHED     (read from CUBE by the title of the
        |     still running --> resume it              workflow's first node, see cache.py)
        |     failed/none
        v
    submit (idempotent, retries transient POST failures)      memory: static settings, plus
        |-- PermanentError ----------------------------> FAILED     what an earlier failed
        |-- TransientError after all attempts ---------> FAILED     workflow of the row
        v                                                           ran out of
        v
    monitor
        |-- SUCCEEDED ---------------------------------> SUCCEEDED
        |-- TIMED_OUT ---------------------------------> TIMED_OUT (not resubmitted)
        |-- FAILED
        |      v
        |   diagnose (in-process, from the failed nodes)
        |      |-- OUT_OF_MEMORY --> room to grow? --yes--> raise THAT node's memory, resubmit
        |      |                                  |no----> FAILED (OUT_OF_MEMORY)
        |      |-- anything else --> attempts left? --yes--> backoff, resubmit unchanged
        |                                            |no---> FAILED
        |-- NODES_DELETED -----> same as "anything else"

Memory retries and ordinary retries are counted separately: a node that needs more memory
should not use up the retries meant for flaky infrastructure, and vice versa.
"""

from __future__ import annotations

import random
import threading
import time
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from typing import Callable, Optional

from loguru import logger

from .cache import ResultCache
from .diagnoser import InlineDiagnoser
from .diagnosis import Cause, Diagnosis
from .errors import OrchestrateError, TransientError
from .memory import next_memory
from .monitor import Outcome, wait_for_workflow
from .pipelines import apply_overrides, apply_resources, resolve_piping_title
from .rows import Job
from .state import JobRecord, JobStatus, OK_STATUSES, RunState
from .submit import WorkflowSubmitter, exponential_backoff


@dataclass
class RunnerConfig:
    pipeline_name: str
    previous_id: int
    max_threads: int = 4
    max_submit_attempts: int = 4      # per submit: transient POST failures
    max_workflow_attempts: int = 2    # per job: workflow ran and failed for a non-memory reason
    backoff_base: float = 2.0
    backoff_cap: float = 60.0
    poll_interval: float = 20.0
    timeout: float = 6 * 3600
    max_poll_failures: int = 5
    fail_fast: bool = False
    # memory
    max_memory_retries: int = 2       # per job: times we raise memory after an OOM
    memory_factor: float = 1.5
    memory_step_mi: int = 512
    max_memory_mi: Optional[int] = None   # extra ceiling below the plugin's own maximum
    base_memory_mi: dict = field(default_factory=dict)  # piping title -> MiB, from the start


@dataclass
class RunSummary:
    records: list[JobRecord]

    @property
    def counts(self) -> Counter:
        return Counter(r.status for r in self.records)

    @property
    def ok(self) -> bool:
        return all(r.status in OK_STATUSES for r in self.records)

    @property
    def problems(self) -> list[JobRecord]:
        return [r for r in self.records if r.status not in OK_STATUSES]

    def headline(self) -> str:
        c = self.counts
        parts = [f"{c[s]} {s.value.lower().replace('_', ' ')}" for s in JobStatus if c[s]]
        return f"{len(self.records)} jobs: " + (", ".join(parts) or "none")


class Orchestrator:
    def __init__(self, client, config: RunnerConfig, state: RunState, cache: ResultCache,
                 diagnoser=None,
                 sleep: Callable[[float], None] = time.sleep,
                 clock: Callable[[], float] = time.monotonic,
                 jitter: Optional[Callable[[float], float]] = None):
        self._client = client
        self._cfg = config
        self._state = state
        self._cache = cache
        self._diagnoser = diagnoser or InlineDiagnoser(client)
        self._sleep = sleep
        self._clock = clock
        jitter = jitter or (lambda d: d * random.uniform(0.5, 1.0))
        self._backoff = exponential_backoff(config.backoff_base, config.backoff_cap, jitter)
        self._submitter = WorkflowSubmitter(
            client, config.max_submit_attempts, self._backoff, sleep)
        self._abort = threading.Event()

    def run(self, jobs: list[Job]) -> RunSummary:
        with ThreadPoolExecutor(max_workers=max(1, self._cfg.max_threads)) as pool:
            records = list(pool.map(self._process_job, jobs))
        self._state.flush()
        return RunSummary(records)

    # ------------------------------------------------------------------ one job
    def _process_job(self, job: Job) -> JobRecord:
        rec = JobRecord(key=job.key, index=job.index, label=job.label)
        if self._abort.is_set():
            return self._finish(rec, JobStatus.NOT_RUN, "", "not started: --failFast tripped")
        try:
            return self._process(job, rec)
        except TransientError as ex:
            return self._fail(rec, ex, "retry later: transient error")
        except OrchestrateError as ex:
            return self._fail(rec, ex)
        except Exception as ex:  # last resort: one bad row must never kill the whole run
            logger.exception(f"job {job.index} crashed")
            return self._fail(rec, ex)

    def _process(self, job: Job, rec: JobRecord) -> JobRecord:
        pipeline = self._client.get_pipeline_def(self._cfg.pipeline_name)
        rec.expected_jobs = pipeline.total_pipings
        decision = self._cache.check(job.key, pipeline.total_pipings)
        if decision.action == "reuse":
            rec.workflow_id = decision.workflow_id
            rec.leaf_node_id = self._client.get_leaf_node(rec.workflow_id)
            logger.info(f"job {job.index}: cached (workflow {rec.workflow_id})")
            return self._finish(rec, JobStatus.CACHED, "",
                                f"reused workflow {rec.workflow_id} from an earlier run")
        resume_id = decision.workflow_id if decision.action == "resume" else None
        next_attempt = decision.last_attempt + 1   # the row's number for its next workflow

        memory = dict(self._cfg.base_memory_mi)
        notes: list[str] = []
        ordinary_failures = memory_raises = 0
        if decision.failed_workflow_id is not None:
            self._learn_from_earlier_failure(pipeline, decision.failed_workflow_id, memory, notes)
        applied: dict[str, int] = {}   # the memory the workflow being watched was started with

        while True:
            rec.attempts += 1
            rec.resources = dict(memory)
            if resume_id is not None:
                # An earlier run's workflow is still going: keep waiting for it, with a
                # fresh time budget, instead of starting the same analysis twice.
                rec.workflow_id, resume_id = resume_id, None
                applied = {}
                notes.append(f"resumed workflow {rec.workflow_id} from an earlier run")
                logger.info(f"job {job.index}: resuming workflow {rec.workflow_id}")
            else:
                nodes_info = apply_overrides(pipeline.fresh_nodes_info(), job.overrides)
                apply_resources(nodes_info, memory, pipeline.pipings)
                rec.workflow_id = self._submitter.submit(
                    pipeline, self._cfg.previous_id, nodes_info, job.key, next_attempt)
                next_attempt += 1
                applied = dict(memory)
                logger.info(f"job {job.index}: workflow {rec.workflow_id} (attempt {rec.attempts})")
            rec.status = JobStatus.RUNNING
            self._state.update(rec)

            result = wait_for_workflow(
                self._client, rec.workflow_id, pipeline.total_pipings,
                poll_interval=self._cfg.poll_interval, timeout=self._cfg.timeout,
                max_poll_failures=self._cfg.max_poll_failures,
                sleep=self._sleep, clock=self._clock)

            if result.outcome is Outcome.SUCCEEDED:
                rec.leaf_node_id = self._client.get_leaf_node(rec.workflow_id)
                return self._finish(rec, JobStatus.SUCCEEDED, "", "; ".join(notes))
            if result.outcome is Outcome.TIMED_OUT:
                return self._finish(rec, JobStatus.TIMED_OUT, "Timeout", result.detail)

            if result.outcome is Outcome.FAILED:
                diagnosis = self._diagnose(rec.workflow_id)
            else:
                diagnosis = Diagnosis(Cause.UNKNOWN, evidence=result.outcome.value)
            rec.error_class = (diagnosis.cause.value if result.outcome is Outcome.FAILED
                               else result.outcome.value)
            rec.message = (f"{result.detail}; diagnosis: {diagnosis.cause.value} "
                           f"({diagnosis.evidence})")
            logger.warning(f"job {job.index}: {rec.message}")

            ignored = self._memory_not_applied(pipeline, diagnosis, applied)
            if ignored:
                return self._finish(rec, JobStatus.FAILED, "MEMORY_NOT_APPLIED",
                                    f"{rec.message}; {ignored}")

            if diagnosis.cause is Cause.OUT_OF_MEMORY:
                why_not = self._raise_memory(pipeline, diagnosis, memory, memory_raises, notes)
                if why_not is None:
                    memory_raises += 1
                    continue   # resubmit straight away: nothing to wait for
                rec.resources = dict(memory)   # what a rerun of this row should start with
                return self._finish(rec, JobStatus.FAILED, Cause.OUT_OF_MEMORY.value,
                                    f"{rec.message}; not retried: {why_not}")

            ordinary_failures += 1
            if ordinary_failures < self._cfg.max_workflow_attempts:
                self._sleep(self._backoff(ordinary_failures))
                continue
            return self._finish(rec, JobStatus.FAILED, rec.error_class, rec.message)

    # ------------------------------------------------------------------ memory
    def _learn_from_earlier_failure(self, pipeline, workflow_id: int, memory: dict[str, int],
                                    notes: list[str]) -> None:
        """A row being run again after a failed workflow starts from what that failure taught.

        The failed workflow is diagnosed like any other; when a node ran out of memory its
        raised memory (from the memory the instance had, within today's ceilings) is where
        this run starts, instead of failing at the old size again.
        """
        diagnosis = self._diagnose(workflow_id)
        if diagnosis.cause is Cause.OUT_OF_MEMORY:
            why_not = self._raise_memory(pipeline, diagnosis, memory, 0, notes)
            if why_not:
                logger.warning(f"earlier workflow {workflow_id} ran out of memory; {why_not}")

    def _memory_not_applied(self, pipeline, diagnosis: Diagnosis,
                            applied: dict[str, int]) -> str:
        """A reason to stop, when CUBE ran a node with less memory than it was asked for.

        CUBE before 6.12.0 accepts ``memory_limit`` in ``nodes_info`` and ignores it. Raising
        memory would then be reported and never happen, and the row would be run again at
        the same size until the retries ran out.
        """
        title = resolve_piping_title(diagnosis.node_title, pipeline.pipings)
        asked, got = applied.get(title), diagnosis.memory_limit_mi
        if asked and got and got < asked:
            return (f"CUBE ran {title!r} with {got}Mi although {asked}Mi was requested: it "
                    f"ignores memory_limit in nodes_info (CUBE 6.12.0 or later applies it)")
        return ""

    def _raise_memory(self, pipeline, diagnosis: Diagnosis, memory: dict[str, int],
                      raised_so_far: int, notes: list[str]) -> Optional[str]:
        """Raise the failing node's memory in ``memory``. Returns None on success, otherwise
        the reason it could not be raised (the job then fails as OUT_OF_MEMORY).

        When the retry budget is spent the raised value is still stored in ``memory`` (just
        not used): the record keeps it so the next run starts where this one would have gone
        next instead of failing at the same size again."""
        title = resolve_piping_title(diagnosis.node_title, pipeline.pipings)  # the first node is tagged
        info = pipeline.pipings.get(title) if title else None
        if info is None:
            return f"cannot map failed node {diagnosis.node_title!r} to a pipeline node"
        current = memory.get(title) or diagnosis.memory_limit_mi or info.memory_limit_mi
        if not current:
            return f"current memory limit of {title!r} is unknown"
        new = next_memory(current, self._cfg.memory_factor, self._cfg.memory_step_mi,
                          self._memory_cap(info.plugin_id))
        if new is None:
            return f"{title!r} is already at the maximum allowed ({current}Mi)"
        memory[title] = new
        if raised_so_far >= self._cfg.max_memory_retries:
            return (f"memory already raised {raised_so_far}x (--maxMemoryRetries); "
                    f"a rerun starts at {new}Mi")
        notes.append(f"{title}: memory {current}Mi -> {new}Mi after out-of-memory")
        logger.warning(f"raising memory of {title!r}: {current}Mi -> {new}Mi, resubmitting")
        return None

    def _memory_cap(self, plugin_id: Optional[int]) -> Optional[int]:
        caps = [self._cfg.max_memory_mi]
        if plugin_id is not None:
            try:
                caps.append(self._client.get_plugin_limits(plugin_id).get("max_memory_limit"))
            except OrchestrateError as ex:
                logger.warning(f"could not read plugin {plugin_id} memory limits: {ex}")
        caps = [c for c in caps if c]
        return min(caps) if caps else None

    def _diagnose(self, workflow_id: int) -> Diagnosis:
        try:
            return self._diagnoser.diagnose(workflow_id)
        except OrchestrateError as ex:   # even the fallback failed: treat as unexplained
            logger.warning(f"could not diagnose workflow {workflow_id}: {ex}")
            return Diagnosis(Cause.UNKNOWN, evidence=f"diagnosis failed: {type(ex).__name__}")

    # ------------------------------------------------------------------ helpers
    def _finish(self, rec: JobRecord, status: JobStatus, error_class: str, message: str):
        rec.status = status
        rec.error_class = error_class
        rec.message = message
        self._state.update(rec)
        if status in (JobStatus.FAILED, JobStatus.TIMED_OUT) and self._cfg.fail_fast:
            self._abort.set()
        return rec

    def _fail(self, rec: JobRecord, ex: BaseException, prefix: str = "") -> JobRecord:
        message = f"{prefix}: {ex}" if prefix else str(ex)
        logger.error(f"job {rec.index} failed ({type(ex).__name__}): {message}")
        return self._finish(rec, JobStatus.FAILED, type(ex).__name__, message)
