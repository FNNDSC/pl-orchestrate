# pl-orchestrate

A _ChRIS_ `ds` plugin that runs a CUBE pipeline once per CSV row and then **monitors** each
workflow, **classifies** failures, **recovers** from them, and **caches** what already
succeeded. It is a generalised, hardened take on the orchestration half of
[pl-dyanon](https://github.com/FNNDSC/pl-dyanon).

> Status: scaffold. Unit tests, a fake-CUBE end-to-end test and a CLI smoke test pass, but it
> has **not been run against a real CUBE** (see [Assumptions to verify](#assumptions-to-verify)).

## What it does

| | |
|---|---|
| **Run** | One workflow per CSV row, `--maxThreads` monitored in parallel. |
| **Monitor** | Synchronous poll loop per workflow (`--pollInterval`, `--timeoutMinutes`). Detects failed/cancelled nodes, deleted nodes and timeouts. |
| **Catch** | Typed errors: `TransientError` (timeouts, 5xx, 429) vs `PermanentError` (401/403, unknown pipeline, bad CSV). Failed workflows are diagnosed down to the failing node and its error code. A bad row fails that row, never the run. |
| **Recover** | Transient scheduling failures are retried with exponential backoff + jitter **idempotently** (see below). A workflow that ran and failed is resubmitted `--maxWorkflowRetries` times. Timed-out jobs are reported, never resubmitted. |
| **Cache** | Pipeline definition fetched once per run. Successful rows are recorded in `run_state.json`; a re-run skips them if their workflow still exists and is fully finished. |
| **Out of memory** | When a workflow fails, `pl-orchestrate` itself reads the failed nodes and works out *why*. If a node was killed for memory, only that node's `memory_limit` is raised (x1.5, at least +512Mi, capped at the plugin maximum) and the workflow is resubmitted automatically. The memory a row needed is remembered, so a re-run starts there. |

The node exits non-zero if any row did not succeed, so it shows red in ChRIS.

### Idempotent submission

Scheduling is a POST. When it times out, the workflow may already exist. Before the first POST
the submitter snapshots the existing workflows for `(pipeline, anchor)`; after a transient
failure it lists again and **adopts** anything new instead of POSTing a second time. If it
cannot tell (the listing also fails) it stops rather than risk a duplicate. This requires that
POSTs from this plugin are serialised, which they are (monitoring stays parallel).

## Usage

```shell
orchestrate --CUBEurl http://cube/api/v1/ --pipelineName "My pipeline" \
    --pipelineParams '{"PACS-query": {"src_ip": "10.0.0.5"}}' \
    --recipients me@example.org --SMTPServer smtp.example.org \
    incoming/ outgoing/
```

`CUBEtoken` and `pluginInstanceID` default to `$CHRIS_USER_TOKEN` and `$CHRIS_PREV_PLG_INST_ID`,
which ChRIS sets for you.

### Input CSV

A column named **`<piping title>.<parameter>`** overrides that parameter of that pipeline node
for the row; blank cells keep the pipeline default. Columns without a dot are carried as the
row's identity (cache key, results table) and do not change the pipeline. Titles and parameter
names must match exactly; a typo is a setup error, not a silent no-op.

```csv
patient,PACS-query.PACSdirective,PACS-retrieve.inputJSONfile
p1,"{""PatientID"": ""021345""}",search_results.json
```

Input must be UTF-8. Stray characters or ragged rows are reported with the line number.

### Re-running after failures

Add `orchestrate` again **as a child of the previous orchestrate node** with the same
arguments. The child receives the parent's output: the CSV (copied forward) and the manifest.
Rows that succeeded are `CACHED`; only the rest run. `--forceRerun` ignores the manifest.

## Output

Everything is written to `<output>/_orchestrate/`:

| File | Content |
|---|---|
| `run_state.json` | Manifest used as the cache; atomic writes, safe to read while running. |
| `results.csv` | One line per row: status, workflow id, leaf node id, attempts, error class, message. |
| `terminal.log` | Full log. |

Statuses: `SUCCEEDED`, `CACHED`, `FAILED`, `TIMED_OUT`, `NOT_RUN` (`--failFast`).
Exit codes: `0` all ok, `1` some rows not ok, `2` setup problem (bad token, CSV, pipeline name).

Notification emails contain only counts, job index, key and error class. **Row contents are
never emailed**; details stay in `results.csv` inside CUBE.

## Registering the plugin in CUBE

```shell
docker build -t docker.io/fnndsc/pl-orchestrate:0.1.0 .
docker push docker.io/fnndsc/pl-orchestrate:0.1.0        # CUBE's compute environment must be able to pull it
docker run --rm docker.io/fnndsc/pl-orchestrate:0.1.0 chris_plugin_info \
    --dock-image docker.io/fnndsc/pl-orchestrate:0.1.0 orchestrate > pl-orchestrate.json
```

Then register `pl-orchestrate.json` with your CUBE (admin site, or `chrs`/`chrisomatic`) and name the
compute environment. Use the full registry name in `--dock-image`. The package has exactly one
`@chris_plugin` entry point; a second one makes `chris_plugin_info` fail with "singleton already registered".

## Layout

```
orchestrate/
  cli.py            chris_plugin entry point (only file that imports chris_plugin)
  app.py            arguments + top-level flow, testable without ChRIS
  runner.py         per-job state machine, thread pool
  submit.py         idempotent workflow submission
  monitor.py        poll loop and outcome classification
  cube_client.py    the single CUBE client; GET retries, POST never
  pipelines.py      nodes_info building and strict overrides
  rows.py           CSV -> jobs
  state.py cache.py manifest, records, cache lookup
  notifications.py  copied unchanged from pl-dyanon
  channels.py       pl-notification email channel
```

## Out-of-memory recovery

```shell
orchestrate ... --pipelineMemory '{"verify-registration": "3Gi"}'   # dedicate memory up front
```

| Option | Default | Meaning |
|---|---|---|
| `--pipelineMemory` | none | JSON `{piping title: memory}` (`2048`, `"512Mi"`, `"2Gi"`) applied from the first submission. |
| `--maxMemoryRetries` | 2 | Memory raises per row. Counted separately from `--maxWorkflowRetries`. |
| `--memoryFactor` / `--memoryStepMi` | 1.5 / 512 | Growth per raise: the larger of the two, rounded up to 256Mi. |
| `--maxMemoryMi` | 0 (none) | Your own ceiling; the plugin's `max_memory_limit` always applies too. |

Diagnosis is built in: no second plugin to build or register. Diagnoses record only the kind of evidence (e.g. `OOMKilled`), never log lines.
Failures that are not memory (timeouts, infrastructure, application errors) never change memory.
When a row hits the plugin maximum or the retry budget it fails as `OUT_OF_MEMORY`, with the memory it should start at next time.

## Assumptions to verify

Written against what pl-dyanon reveals about CUBE, not against a live server. Check these first:

1. `GET /pipelines/<id>/workflows/` lists workflows and exposes the anchor as
   `previous_plugin_inst_id` (or `previous_plugin_inst`). If the field is absent the filter is
   skipped; the before/after comparison still works. (`CubeClient.list_workflow_ids`)
2. Workflow counters are `finished_jobs`, `errored_jobs`, ... as pl-dyanon reads them.
3. Plugin instances expose `status`, and, if your CUBE has them, `summary` and `error_code`.
4. Pipings without parameters do not appear in `nodes_info` (same as pl-dyanon).
5. `pl-notification` 0.1.0 takes the parameters pl-dyanon passes.
6. `memory_limit` is accepted per node in `nodes_info` when creating a workflow, and is validated against the plugin's min/max.
7. The failing instance's `summary.compute.return.job_logs` (last ~1800 characters) contains the runtime's OOM signal (`OOMKilled` on Kubernetes/Docker, exit 137 on Swarm). Without it a memory failure is classed as an application error and not raised.
8. CUBE `error_code` meanings (CODE13 = timeout, others infrastructure) are inferred from CUBE's log messages.
9. Nothing else is submitting workflows for the same pipeline and anchor at the same moment.

## Not included (deliberately)

* The reduce step (`pl-topologicalcopy` + reduce pipeline) from pl-dyanon.
* Domain adapters, e.g. folding `Search_<tag>` columns into a PACS directive. Implement them
  as a function returning `rows.Job` objects. The same goes for classifying "PACS returned
  nothing" as a distinct outcome rather than a failure.
* Resuming a workflow from the failed node. Recovery resubmits the whole row; the failed branch
  is left in the feed for inspection.

## Development

```shell
pip install -e ".[dev]" && pytest
docker build -t localhost/fnndsc/pl-orchestrate .
```

`notifications.py` and `LICENSE` come from pl-dyanon, and `pipelines.py` is adapted from its
`pipeline.py`. Update the copyright holder in `LICENSE` to suit.
