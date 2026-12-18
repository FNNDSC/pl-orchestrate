"""Argument parsing and the testable top-level flow (no chris_plugin import here)."""

from __future__ import annotations

import copy
import json
import os
import shutil
import time
from argparse import ArgumentDefaultsHelpFormatter, ArgumentParser, Namespace
from pathlib import Path

from loguru import logger

from . import __version__
from .cache import MANIFEST_NAME, WORK_DIR_NAME, ResultCache, load_previous
from .channels import PlNotificationChannel
from .cube_client import CubeClient
from .diagnoser import InlineDiagnoser
from .errors import OrchestrateError, PermanentError
from .memory import to_mi
from .notifications import (ConsoleChannel, NotificationContext, NotificationEvent,
                            NotificationManager)
from .pipelines import apply_overrides
from .rows import find_csvs, load_jobs
from .runner import Orchestrator, RunnerConfig, RunSummary
from .state import RunState, write_results_csv

EXIT_OK, EXIT_JOBS_FAILED, EXIT_SETUP_FAILED = 0, 1, 2
PIPELINE_LABEL = "orchestrate"

parser = ArgumentParser(description="Run a CUBE pipeline per CSV row, monitor it, retry "
                                    "what fails, and skip what already succeeded.",
                        formatter_class=ArgumentDefaultsHelpFormatter)
parser.add_argument("-V", "--version", action="version", version=f"%(prog)s {__version__}")
parser.add_argument("--pattern", default="**/*.csv", help="glob of input CSV files")
parser.add_argument("--searchParam", default="",
                    help="'<piping title>.<parameter>' that receives every Search_<tag> column "
                         "of a row as one JSON object, e.g. 'PACS-query.PACSdirective'")
parser.add_argument("--columnMap", default="",
                    help='JSON {"<column>": "<piping title>.<parameter>"} for columns such as '
                         '"Dicom path" whose header cannot name the target')
parser.add_argument("--skipColumn", default="",
                    help="rows with anything in this column (e.g. status) are skipped")
parser.add_argument("--pluginInstanceID", default="",
                    help="plugin instance to anchor workflows on (default: $CHRIS_PREV_PLG_INST_ID)")
parser.add_argument("--CUBEurl", default="http://localhost:8000/api/v1/",
                    help="CUBE URL including the api version")
parser.add_argument("--CUBEtoken", default="", help="CUBE token (default: $CHRIS_USER_TOKEN)")
parser.add_argument("--pipelineName", required=True, help="name of the pipeline to run per row")
parser.add_argument("--pipelineParams", default="",
                    help='JSON {"<piping title>": {"<param>": value}} applied to every row; '
                         "CSV columns named '<piping title>.<param>' override it per row")
parser.add_argument("--maxThreads", type=int, default=4, help="jobs monitored in parallel")
parser.add_argument("--maxRetries", type=int, default=4,
                    help="attempts to schedule one workflow when the POST fails transiently")
parser.add_argument("--maxWorkflowRetries", type=int, default=1,
                    help="resubmissions of a workflow that ran and failed")
parser.add_argument("--retryBackoff", type=float, default=2.0, help="base backoff seconds")
parser.add_argument("--pollInterval", type=float, default=20.0, help="seconds between polls")
parser.add_argument("--timeoutMinutes", type=float, default=360.0,
                    help="per-job wait limit; a timed-out job is reported, not resubmitted")
parser.add_argument("--forceRerun", action="store_true", help="ignore the result cache")
parser.add_argument("--failFast", action="store_true",
                    help="stop starting new jobs after the first failure")
parser.add_argument("--pipelineMemory", default="",
                    help='JSON {"<piping title>": "8Gi"}: memory to dedicate to those nodes '
                         "from the first attempt (MiB integer, '512Mi' or '2Gi'); must not exceed "
                         "the plugin's maximum or CUBE rejects the workflow")
parser.add_argument("--maxMemoryRetries", type=int, default=2,
                    help="times to raise a node's memory and rerun after an out-of-memory failure")
parser.add_argument("--memoryFactor", type=float, default=1.5,
                    help="memory multiplier per raise (at least --memoryStepMi is always added)")
parser.add_argument("--memoryStepMi", type=int, default=512, help="minimum MiB added per raise")
parser.add_argument("--maxMemoryMi", type=int, default=0,
                    help="never raise a node beyond this many MiB (0: only the plugin's own maximum)")
parser.add_argument("--recipients", default="", help="comma separated notification emails")
parser.add_argument("--SMTPServer", default="", help="SMTP server for notifications")


def parse_static_overrides(raw: str) -> dict:
    if not raw.strip():
        return {}
    try:
        data = json.loads(raw)
    except ValueError as ex:
        raise PermanentError(f"--pipelineParams is not valid JSON: {ex}") from ex
    if not isinstance(data, dict) or not all(isinstance(v, dict) for v in data.values()):
        raise PermanentError('--pipelineParams must look like {"title": {"param": value}}')
    return data


def parse_column_map(raw: str) -> dict:
    if not raw.strip():
        return {}
    try:
        data = json.loads(raw)
    except ValueError as ex:
        raise PermanentError(f"--columnMap is not valid JSON: {ex}") from ex
    if not isinstance(data, dict) or not all(isinstance(v, str) for v in data.values()):
        raise PermanentError('--columnMap must look like {"column": "piping title.parameter"}')
    return data


def parse_pipeline_memory(raw: str) -> dict:
    if not raw.strip():
        return {}
    try:
        data = json.loads(raw)
    except ValueError as ex:
        raise PermanentError(f"--pipelineMemory is not valid JSON: {ex}") from ex
    if not isinstance(data, dict):
        raise PermanentError('--pipelineMemory must look like {"piping title": "8Gi"}')
    return {str(title): to_mi(value) for title, value in data.items()}


def check_options(options: Namespace) -> None:
    """Reject values that cannot work, before anything is submitted (exit code 2)."""
    rules = [
        ("maxThreads", 1, "at least 1"),
        ("maxRetries", 1, "at least 1: it counts attempts to schedule a workflow, not retries"),
        ("maxWorkflowRetries", 0, "0 or more"),
        ("maxMemoryRetries", 0, "0 or more"),
        ("retryBackoff", 0, "0 or more"),
        ("memoryStepMi", 0, "0 or more"),
        ("maxMemoryMi", 0, "0 or more (0 means only the plugin's own maximum applies)"),
    ]
    for name, least, text in rules:
        if getattr(options, name) < least:
            raise PermanentError(f"--{name} must be {text}, not {getattr(options, name)}")
    if options.pollInterval < 0:
        raise PermanentError(f"--pollInterval must be 0 or more, not {options.pollInterval}")
    if options.timeoutMinutes <= 0:
        raise PermanentError(f"--timeoutMinutes must be above 0, not {options.timeoutMinutes}")
    if options.memoryFactor < 1:
        raise PermanentError(f"--memoryFactor must be 1 or more (it is a multiplier that "
                             f"raises memory), not {options.memoryFactor}")


def check_pipeline_memory(client, pipeline, base_memory: dict) -> None:
    """Each --pipelineMemory value must be within its plugin's min and max, or CUBE would
    reject every workflow with HTTP 400 and the run would end with every row failed."""
    unknown = sorted(set(base_memory) - set(pipeline.pipings))
    if unknown:
        raise PermanentError(f"--pipelineMemory names nodes the pipeline does not have: "
                             f"{unknown}; available: {sorted(pipeline.pipings)}")
    for title, mi in base_memory.items():
        plugin_id = pipeline.pipings[title].plugin_id
        if plugin_id is None:
            continue
        limits = client.get_plugin_limits(plugin_id)
        low, high = limits.get("min_memory_limit"), limits.get("max_memory_limit")
        if high and mi > high:
            raise PermanentError(f"--pipelineMemory {title!r}: {mi}Mi is above the plugin's "
                                 f"maximum of {high}Mi")
        if low and mi < low:
            raise PermanentError(f"--pipelineMemory {title!r}: {mi}Mi is below the plugin's "
                                 f"minimum of {low}Mi")


def build_notifier(client, options: Namespace) -> NotificationManager:
    """Console always; email through pl-notification only if both options are given."""
    mgr = NotificationManager()
    mgr.register_channel(ConsoleChannel())
    results = ["console"]
    if options.recipients and options.SMTPServer:
        mgr.register_channel(PlNotificationChannel(client, options.SMTPServer))
        results.append(PlNotificationChannel.name)
    mgr.configure_routing(NotificationEvent.START, ["console"])
    mgr.configure_routing(NotificationEvent.SUCCESS, results)
    mgr.configure_routing(NotificationEvent.ERROR, results)
    mgr.configure_routing(NotificationEvent.END, ["console"])
    return mgr


def summary_message(summary: RunSummary, limit: int = 20) -> str:
    """Email body. Deliberately has no row contents (patient IDs etc.): only job index,
    key and error class. Details live in results.csv inside CUBE."""
    lines = [summary.headline()]
    for rec in summary.problems[:limit]:
        lines.append(f"- job {rec.index} [{rec.key}] {rec.status.value} {rec.error_class}".rstrip())
    if len(summary.problems) > limit:
        lines.append(f"... and {len(summary.problems) - limit} more")
    if summary.problems:
        lines.append("See _orchestrate/results.csv in this feed for details.")
    return "\n".join(lines)


def run_plugin(options: Namespace, inputdir: Path, outputdir: Path, client=None,
               sleep=time.sleep) -> int:
    work = outputdir / WORK_DIR_NAME
    work.mkdir(parents=True, exist_ok=True)
    logger.add(work / "terminal.log")

    mgr = None
    extra: dict = {}
    try:
        check_options(options)
        token = options.CUBEtoken or os.environ.get("CHRIS_USER_TOKEN", "")
        prev = options.pluginInstanceID or os.environ.get("CHRIS_PREV_PLG_INST_ID", "")
        if not token or not prev:
            raise PermanentError("need --CUBEtoken/$CHRIS_USER_TOKEN and "
                                 "--pluginInstanceID/$CHRIS_PREV_PLG_INST_ID")
        previous_id = int(prev)
        client = client or CubeClient(options.CUBEurl, token)
        mgr = build_notifier(client, options)
        extra = {"plugin_instance_id": previous_id, "recipients": options.recipients}

        static = parse_static_overrides(options.pipelineParams)
        base_memory = parse_pipeline_memory(options.pipelineMemory)
        client.health_check()
        files = find_csvs(inputdir, options.pattern)
        if not files:
            raise PermanentError(f"no input files match {options.pattern!r} in the input directory")
        fingerprint = {"pipeline": options.pipelineName, "static": static}
        jobs = load_jobs(files, static, fingerprint, options.searchParam,
                         parse_column_map(options.columnMap), options.skipColumn)
        pipeline = client.get_pipeline_def(options.pipelineName)  # fail fast on a bad name
        for job in jobs:  # a wrong node title or parameter stops the run before anything is submitted
            try:
                apply_overrides(copy.deepcopy(pipeline.nodes_info), job.overrides)
            except PermanentError as ex:
                raise PermanentError(f"row {job.index + 1}: {ex}") from ex
        check_pipeline_memory(client, pipeline, base_memory)
    except (OrchestrateError, ValueError) as ex:
        logger.error(f"setup failed: {ex}")
        if mgr is not None:
            mgr.notify(NotificationContext(NotificationEvent.ERROR, PIPELINE_LABEL,
                                           "setup", f"setup failed: {type(ex).__name__}",
                                           ex, extra=extra))
        return EXIT_SETUP_FAILED

    for src in files:  # carry inputs forward so a child run can find the CSV again
        dest = outputdir / src.relative_to(inputdir)
        dest.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(src, dest)

    previous = load_previous(inputdir)
    state = RunState(work / MANIFEST_NAME, records=previous)
    cache = ResultCache(previous, client, enabled=not options.forceRerun)
    cfg = RunnerConfig(
        pipeline_name=options.pipelineName, previous_id=previous_id,
        max_threads=options.maxThreads, max_submit_attempts=options.maxRetries,
        max_workflow_attempts=options.maxWorkflowRetries + 1,
        backoff_base=options.retryBackoff, poll_interval=options.pollInterval,
        timeout=options.timeoutMinutes * 60, fail_fast=options.failFast,
        max_memory_retries=options.maxMemoryRetries, memory_factor=options.memoryFactor,
        memory_step_mi=options.memoryStepMi, max_memory_mi=options.maxMemoryMi or None,
        base_memory_mi=base_memory)
    diagnoser = InlineDiagnoser(client)

    mgr.notify(NotificationContext(NotificationEvent.START, PIPELINE_LABEL,
                                   message=f"starting {len(jobs)} jobs", extra=extra))
    try:
        summary = Orchestrator(client, cfg, state, cache, diagnoser=diagnoser,
                               sleep=sleep).run(jobs)
    finally:
        state.flush()
    write_results_csv(work / "results.csv", summary.records)

    event = NotificationEvent.SUCCESS if summary.ok else NotificationEvent.ERROR
    mgr.notify(NotificationContext(event, PIPELINE_LABEL, message=summary_message(summary),
                                   extra=extra))
    mgr.notify(NotificationContext(NotificationEvent.END, PIPELINE_LABEL,
                                   message=summary.headline(), extra=extra))
    return EXIT_OK if summary.ok else EXIT_JOBS_FAILED
