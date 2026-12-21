# pl-orchestrate

[![MIT License](https://img.shields.io/github/license/FNNDSC/pl-orchestrate)](LICENSE)

A [_ChRIS_](https://chrisproject.org) `ds` plugin that runs a CUBE pipeline **once per row of a CSV**, then
**monitors** every workflow, **retries** what fails, **raises memory** for nodes that ran out of it, **caches**
what already succeeded, and **notifies** you when it is done.

It is a hardened take on the orchestration half of [pl-dyanon](https://github.com/FNNDSC/pl-dyanon), and it
reads the same CSV layout as the
[bulk query/retrieve tutorial](https://chrisproject.org/docs/tutorials/bulk_query_retrieve).


## Contents

- [What it does](#what-it-does)
- [Quick start](#quick-start)
- [Running it](#running-it) (ChRIS, Docker, Python)
- [Input CSV](#input-csv)
- [Options](#options)
- [Examples](#examples)
- [Output](#output)
- [Re-running and the cache](#re-running-and-the-cache)
- [Failures and recovery](#failures-and-recovery)
- [Notifications](#notifications)
- [Developing](#developing)
- [Building and registering in CUBE](#building-and-registering-in-cube)
- [Troubleshooting](#troubleshooting)

## What it does

| | |
|---|---|
| **Run** | One workflow per CSV row; up to `--maxThreads` are monitored in parallel. |
| **Monitor** | Each workflow is polled (`--pollInterval`) until it finishes, fails, loses nodes or exceeds `--timeoutMinutes`. |
| **Catch** | Errors are typed: *transient* (timeouts, 5xx, 429) or *permanent* (401/403, unknown pipeline, bad CSV). A bad row fails that row, never the whole run. |
| **Retry** | A scheduling request that times out is retried with backoff, after looking in CUBE for a workflow the timed-out request may already have created (see [Failures and recovery](#failures-and-recovery)). A workflow that ran and failed is resubmitted `--maxWorkflowRetries` times. A job that is merely slow is reported as timed out, never resubmitted. |
| **Fix memory** | A failed workflow is diagnosed. If a node was killed for lack of memory, only that node's memory is raised and the workflow is run again automatically (needs CUBE 6.12.0 or later and a CUBE that keeps the evidence; see [Failures and recovery](#failures-and-recovery)). |
| **Cache** | Rows are found again in CUBE by the title of their workflow's first node. A re-run skips rows whose workflow finished, keeps waiting for ones still running, and submits only the rest. |
| **Notify** | Optional email summary when the run ends. Row contents (patient identifiers, paths) are never emailed. |

### How a row travels

```
CSV row ─► already succeeded? ─yes─► CACHED
              │ no
              ▼
        submit workflow ─► watch it ─► SUCCEEDED
              ▲                │
              │                ├─► still running at the time limit ─► TIMED_OUT (reported, not resubmitted)
              │                │
              │                └─► failed ─► diagnose the failed node
              │                                 ├─ out of memory ─► raise that node's memory ─┐
              └──── retries left? back off ◄────┴─ any other cause                            │
                                                                                              │
              └─────────────────────────────── resubmit at once ◄───────────────────────────┘
```

## Quick start

1. Put your CSV in a ChRIS feed (for example with `pl-dircopy`).
2. Add **pl-orchestrate** as a child of that node and set at least `--pipelineName`.
3. Run it. When it finishes, open `_orchestrate/results.csv` in the new node's output.

The same thing from a terminal:

```shell
orchestrate --CUBEurl http://localhost:8000/api/v1/ \
            --CUBEtoken "$TOKEN" --pluginInstanceID 12 \
            --pipelineName "My pipeline" \
            incoming/ outgoing/
```

## Running it

### In ChRIS (the normal way)

1. Make sure the plugin is registered in your CUBE ([how](#building-and-registering-in-cube)).
2. In the ChRIS UI, create or open a feed whose root node contains your input CSV.
3. Choose **+ Add a Child Node** on that node and pick `pl-orchestrate`.
4. Fill in the parameters (see [Options](#options)) and run.

ChRIS supplies the CUBE token and the id of the node you attached to (`$CHRIS_USER_TOKEN`,
`$CHRIS_PREV_PLG_INST_ID`). The workflows are created as children of that node. You only need to pass
`--CUBEurl` and `--pipelineName`, plus whatever your CSV needs.

### With Docker

```shell
docker run --rm \
    -v "$PWD/incoming:/incoming:ro" -v "$PWD/outgoing:/outgoing" \
    docker.io/fnndsc/pl-orchestrate:0.1.0 \
    orchestrate --CUBEurl http://cube.example.org:8000/api/v1/ \
                --CUBEtoken "$TOKEN" --pluginInstanceID 12 \
                --pipelineName "My pipeline" \
                /incoming /outgoing
```

The container must be able to reach CUBE over the network. `localhost` inside a container is the container
itself; use the host's address (for example `--network host` on Linux) to reach a CUBE running on your machine.

### With Python

```shell
python3 -m venv venv && . venv/bin/activate
pip install .                         # or: pip install -e ".[dev]" to develop
orchestrate --help
orchestrate --CUBEurl ... --pipelineName "My pipeline" incoming/ outgoing/
```

Developed and tested on Python 3.12, which is what the image uses.

### Getting a token and a node id

The plugin needs a CUBE token and the id of an existing plugin instance to attach the workflows to.

```shell
# token
curl -s -H 'Content-Type: application/json' \
     -d '{"username": "<user>", "password": "<password>"}' \
     http://localhost:8000/api/v1/auth-token/
# -> {"token": "..."}
```

The node id is the `id` of an existing plugin instance, for example one listed at
`/api/v1/plugins/instances/`. Inside ChRIS both are supplied for you.

For local development, a throwaway CUBE can be started with the scripts in
[ChRIS_ultron_backEnd](https://github.com/FNNDSC/ChRIS_ultron_backEnd).

## Input CSV

The file is read as UTF-8 and may be separated by **commas, tabs or semicolons** (the delimiter is detected from
the header line). The first row is the header. Each following row becomes one workflow. Rows that are
identical stay separate workflows.

Every `*.csv` under the input directory is read (`--pattern`, default `**/*.csv`, so sub-folders count), except
the plugin's own `_orchestrate/` folder. If you get more workflows than rows, look for other CSV files in the
input, or narrow it: `--pattern input.csv`.

### The bulk query/retrieve CSV

A CSV laid out as in the tutorial needs no renaming. Three options say where its values go. Columns that none of
them mentions (such as `Folder name`) do not change the pipeline. They identify the row: they are part of the cache
key, and the first three appear as the row's label in `results.csv`. A cell containing commas or quotes must be
quoted, with quotes doubled (`""`).

```csv
Folder name,Search_PatientID,Search_StudyDate,Search_Modality,Dicom path,Dicom anonymized path,Nifti path,status
sub-MAP-CGYP-ses06,PATIENT_001,20261216,OT,/neuro/dicom/sub-MAP-CGYP-ses06,/neuro/anon/sub-MAP-CGYP-ses06,/neuro/nifti/sub-MAP-CGYP-ses06,
sub-MAP-N1AU-ses74,PATIENT_002,20261216,OT,/neuro/dicom/sub-MAP-N1AU-ses74,/neuro/anon/sub-MAP-N1AU-ses74,/neuro/nifti/sub-MAP-N1AU-ses74,
```

```shell
orchestrate --pipelineName "<pipeline run once per row>" \
    --searchParam 'PACS-query.PACSdirective' \
    --columnMap '{"Dicom path": "PACS-retrieve.dicomPath", "Nifti path": "Convert.outputPath"}' \
    --skipColumn status \
    incoming/ outgoing/
```

| Option | What it does for each row |
|---|---|
| `--searchParam` | Folds every `Search_<tag>` column into one JSON object and sets it as the named node parameter. `Search_PatientID=PATIENT_001`, `Search_StudyDate=20261216` become `{"PatientID": "PATIENT_001", "StudyDate": "20261216"}`. Blank cells are left out, so they do not filter on that tag. Values such as `*sag t1*` are passed through untouched. A row whose `Search_` cells are **all** blank is refused, since it would query without any filter. |
| `--columnMap` | Sends columns whose header cannot carry a target, such as `Dicom path`, to a `<node title>.<parameter>`. |
| `--skipColumn` | Skips every row that has anything in this column. The tutorial uses `status`: put any character there to skip a row, clear it to include the row again. |

The columns these options name must exist in the file's header. A misspelled `--skipColumn`, a `--columnMap` column that is not there, or `--searchParam` on a file without `Search_` columns stops the run during setup and lists the columns the file has. A row with every cell empty, such as the `,,,` lines a spreadsheet often leaves at the end, is skipped with a warning that gives its line number; it does not stop the run and it does not run the pipeline with its defaults.

`PACS-query.PACSdirective`, `PACS-retrieve.dicomPath` and `Convert.outputPath` in these examples must be replaced
with your pipeline's real node titles and parameter names. If a name is wrong, the run stops in setup and lists
the valid ones. Date values follow the tutorial: `YYYYMMDD`, and `*pattern*` only for study and series
descriptions.

The three path columns must be **world-writable** folders under `/neuro`, or the pipeline will not be able to
push data there.

### Settings shared by every row

`--pipelineParams` sets a parameter for all rows. A value taken from the CSV through `--searchParam` or `--columnMap` wins for its row.

```shell
--pipelineParams '{"PACS-query": {"PACSname": "PACSDCM"}, "PACS-retrieve": {"PFDCMurl": "http://pfdcm:4005"}}'
```

## Options

Every option has a default except `--pipelineName`. Run `orchestrate --help` for the same list.

### Input and mapping

| Option | Default | Details |
|---|---|---|
| `--pattern` | `**/*.csv` | Glob of CSV files in the input directory. |
| `--searchParam` | none | `<node title>.<parameter>` that receives each row's `Search_<tag>` columns as one JSON object. |
| `--columnMap` | none | JSON object `{"<column>": "<node title>.<parameter>"}`. |
| `--skipColumn` | none | Skip rows with any value in this column, such as `status`. |
| `--pipelineParams` | none | JSON `{"<node title>": {"<parameter>": value}}` applied to every row. |

### CUBE and the pipeline

| Option | Default | Details |
|---|---|---|
| `--pipelineName` | **required** | Name of the pipeline to run per row. It must exist in CUBE. |
| `--CUBEurl` | `http://localhost:8000/api/v1/` | CUBE address, including the API version. |
| `--CUBEtoken` | `$CHRIS_USER_TOKEN` | CUBE token. |
| `--pluginInstanceID` | `$CHRIS_PREV_PLG_INST_ID` | The plugin instance the workflows are attached to. |

### Running and monitoring

| Option | Default | Details |
|---|---|---|
| `--maxThreads` | `4` | Workflows scheduled and monitored in parallel. |
| `--pollInterval` | `20` | Seconds between checks of a workflow. |
| `--timeoutMinutes` | `360` | How long to wait for one job. A job still running then is marked `TIMED_OUT` and is **not** resubmitted; a re-run waits for it again with a fresh limit. |
| `--failFast` | off | Stop starting new rows after the first failure. Rows not started are `NOT_RUN`. |

### Retrying

| Option | Default | Details |
|---|---|---|
| `--maxRetries` | `4` | Attempts to schedule one workflow when the request fails transiently (timeout, 5xx, 429). At least 1: it counts attempts, not retries. |
| `--retryBackoff` | `2.0` | Base wait in seconds; it grows with each attempt, with jitter. |
| `--maxWorkflowRetries` | `1` | Times to resubmit a workflow that ran and failed for a reason other than memory. |

### Memory

| Option | Default | Details |
|---|---|---|
| `--pipelineMemory` | none | JSON `{"<node title>": "3Gi"}`: memory to give those nodes from the first attempt. Accepts MiB numbers, `512Mi`, `2Gi`. Each value is checked against its plugin's minimum and maximum before anything is submitted; a value outside them stops the run (exit code 2) instead of failing every row. |
| `--maxMemoryRetries` | `2` | Times to raise a node's memory after an out-of-memory failure. Counted separately from `--maxWorkflowRetries`. |
| `--memoryFactor` | `1.5` | Multiplier per raise. |
| `--memoryStepMi` | `512` | Least MiB added per raise. A raise is the larger of factor and step, rounded up to 256 MiB. |
| `--maxMemoryMi` | `0` | Your own ceiling in MiB for raised memory, and for the memory a re-run takes over from an earlier failed attempt. `0` means only the plugin's own maximum applies. |

### Cache

| Option | Default | Details |
|---|---|---|
| `--forceRerun` | off | Ignore earlier workflows and submit every row again, as a new attempt. |

### Notifications

| Option | Default | Details |
|---|---|---|
| `--recipients` | none | Comma-separated email addresses. |
| `--SMTPServer` | none | SMTP server used to send them. Both options are needed for email. |

### Other

| Option | Details |
|---|---|
| `-V`, `--version` | Print the version. |
| `-h`, `--help` | Print the options. |

## Examples

**Smallest run.** Every row uses the pipeline's defaults:
```shell
orchestrate --pipelineName "My pipeline" incoming/ outgoing/
```

**More parallelism and an email at the end:**
```shell
orchestrate --pipelineName "My pipeline" --maxThreads 8 \
            --recipients me@example.org --SMTPServer smtp.example.org \
            incoming/ outgoing/
```

**The tutorial CSV, with memory set up front for a heavy node:**
```shell
orchestrate --pipelineName "<pipeline>" \
            --searchParam 'PACS-query.PACSdirective' --skipColumn status \
            --columnMap '{"Dicom path": "PACS-retrieve.dicomPath"}' \
            --pipelineMemory '{"verify-registration": "4Gi"}' \
            incoming/ outgoing/
```

**Be patient with slow jobs, and give memory trouble more room:**
```shell
orchestrate --pipelineName "<pipeline>" --timeoutMinutes 720 --pollInterval 60 \
            --maxMemoryRetries 4 --memoryFactor 2 --maxMemoryMi 32768 \
            incoming/ outgoing/
```

**Stop on the first failure, with no retries, while debugging a new pipeline:**
```shell
orchestrate --pipelineName "<pipeline>" --failFast --maxWorkflowRetries 0 --maxMemoryRetries 0 \
            incoming/ outgoing/
```

**Run everything again, ignoring what already succeeded:**
```shell
orchestrate --pipelineName "<pipeline>" --forceRerun incoming/ outgoing/
```

## Output

Everything is written to `<output>/_orchestrate/`.

| File | Content |
|---|---|
| `results.csv` | One line per row: `index`, `key`, `label`, `status`, `workflow_id`, `leaf_node_id`, `attempts`, `error_class`, `message`, `memory_mi`, `updated_at`. |
| `run_state.json` | A progress file for you to read; written atomically, so it is safe to open while the run is going. A re-run does **not** need it: it looks at CUBE. |
| `terminal.log` | The full log. |

**Row statuses**

| Status | Meaning |
|---|---|
| `SUCCEEDED` | The workflow finished with every node successful. |
| `CACHED` | An earlier run already succeeded and its workflow still exists; nothing was submitted. |
| `FAILED` | Could not be scheduled, or ran and failed after all retries. `error_class` says why (for example `OUT_OF_MEMORY`, `MEMORY_NOT_APPLIED`, `INFRASTRUCTURE`, `APPLICATION_ERROR`) and `message` gives details without log text. |
| `TIMED_OUT` | Still running when the time limit was reached. It is left running in CUBE and not resubmitted. A re-run picks it up again. |
| `NOT_RUN` | Never started because of `--failFast`. |

**Exit codes**

| Code | Meaning |
|---|---|
| `0` | Every row succeeded or was cached. |
| `1` | At least one row did not succeed. The node shows as failed in ChRIS. |
| `2` | Setup failed: bad token, bad CSV, unknown pipeline, or a wrong node title or parameter. Nothing was submitted. |

`memory_mi` in `results.csv` shows the memory a row's nodes were raised to, per node title.

## Re-running and the cache

Nothing is stored between runs in files. Every workflow is submitted with a title on its first node that says which
row and which attempt it is, for example `PACS-query [orch-0f3a9c1d5b7e2a64.a2]` (a fingerprint of the row, then
the attempt number). A new run finds earlier work by searching CUBE for those titles under the node it is attached
to.

To resume after a partial failure, **add `pl-orchestrate` again to the same data node** (the one that holds your
CSV), with the same options. Do not add it as a child of the previous orchestrate node: that node ends with exit
code 1 when any row failed, and CUBE cancels every child of a node that finished with an error, so the child would
never start. A sibling of the first run is not affected.

For every row the newest earlier attempt is read once and what CUBE reports now decides:

| The earlier workflow is | The re-run |
|---|---|
| finished and intact (even if the earlier run had timed out waiting for it) | marks the row `CACHED`; nothing is submitted |
| still running (the earlier run timed out, was killed or lost contact) | keeps waiting for **that** workflow, with a fresh `--timeoutMinutes`; no second one is started |
| failed, cancelled, partly deleted or gone | submits the row again as the next attempt |

Submitting a second workflow for one that is merely slow would repeat the PACS retrieve and write results into
the same feed twice, which is why running workflows are resumed.

A row counts as the same row when its fingerprint is the same: the pipeline name, the shared settings, **every cell
of the row** and the values it resolves to. Edit any cell, or change `--searchParam`, `--columnMap` or a shared
setting that reaches the row, and that row is a new row and runs again. Two identical rows in one file are kept
apart, so each gets its own workflow.

If the earlier attempt failed because a node ran out of memory, the re-run starts from the raised memory instead
of failing at the old size again, limited to today's `--maxMemoryMi` and the plugin's maximum (it reads the failed
node's `memory_limit` from CUBE). `--forceRerun` ignores everything that finished and submits every row again as a
new attempt.

## Failures and recovery

**Scheduling fails (timeout, 5xx, 429).** The request is retried with backoff up to `--maxRetries` times. A
timed-out request may have succeeded, so before sending it again the plugin searches for it. Every submission gives
the first node of its workflow a title made of the row and the attempt (for example
`PACS-query [orch-0f3a9c1d5b7e2a64.a1]`), and the search looks only under the plugin's own node for exactly that
title. If it is found, that workflow is used instead of creating a second one; workflows of other users, other feeds
or other rows can never be mistaken for it. The search is repeated after the wait, right before each new request.
If the plugin cannot tell, it stops for that row. One narrow case remains: a request that CUBE only completes
*after* the last search, which can create a second workflow for the row. Nothing in the REST API can rule that out.

**A workflow ran and failed.** The failed nodes are read to find out why:

| Cause | What happens |
|---|---|
| **Out of memory** | The failing node's memory is raised and the workflow is submitted again straight away, up to `--maxMemoryRetries` times. |
| Timeout, infrastructure problem, application error, or unknown | Memory is never changed. The workflow is retried after a backoff, up to `--maxWorkflowRetries` times. |

Memory is recognised from the signal in the job's logs: `OOMKilled`, `MemoryError`, `bad_alloc`, "cannot allocate
memory", or an exit code 137 message. Cancelled nodes are what CUBE does to the children of a failed node, so they
are never treated as the cause.

**Memory recovery does not work yet on current CUBE releases.** The `OOMKilled` signal is appended to the job's
logs by pman's Kubernetes manager. On CUBE 6.12.0 those logs are overwritten by CUBE's own data-delete job within
about 0.1 seconds of the failure, so the signal is gone before the plugin can read it and the kill is classed as
an application error; memory is **not** raised. This is a CUBE bug, not a plugin one: with a candidate fix in CUBE
the same code raised the memory correctly. Until a CUBE release contains that fix, treat the memory options as
inactive. The Docker and Swarm managers never record the signal at all, so a laptop running miniChRIS behaves the
same way.

**CUBE 6.12.0 or later is required for per-node memory.** CUBE 6.11.0 and earlier accept `memory_limit` in the
workflow request and silently ignore it. The plugin compares the `memory_limit` of the node it reads back with what
it asked for. When CUBE ran the node smaller than requested, the row fails with `error_class` `MEMORY_NOT_APPLIED`
and a message naming both values, instead of looping at the same size.

A raise is the larger of `--memoryFactor` times the current memory and `--memoryStepMi` more, rounded up to
256 MiB, and capped by `--maxMemoryMi` and by the plugin's own maximum. If the node is already at the maximum, or
the retries are used up, the row fails as `OUT_OF_MEMORY` and the message says which. Only the kind of evidence is
recorded, never a log line, because the logs of an imaging job can contain patient data.

**A job is slow.** It is reported as `TIMED_OUT` and left alone. Waiting is the only safe choice; resubmitting
could run the same analysis twice. A re-run resumes waiting for it (see above).

## Notifications

With `--recipients` and `--SMTPServer`, an email is sent through the `pl-notification` plugin when the run ends,
with the counts and the rows that did not succeed (index, key and error class). It never contains row contents,
paths or log text. Details are in `results.csv`, inside CUBE. Progress is also printed to the console and the log
file whatever you choose.

## Developing

```shell
git clone https://github.com/FNNDSC/pl-orchestrate
cd pl-orchestrate
python3 -m venv venv && . venv/bin/activate
pip install -r requirements.txt
pip install -e ".[dev]"
pytest
```

**Layout**

```
orchestrate/
  cli.py            the chris_plugin entry point; the only file that imports chris_plugin
  app.py            options and the top-level flow, testable without ChRIS
  rows.py           CSV -> jobs: delimiter detection, --searchParam/--columnMap/--skipColumn
  runner.py         per-job state machine and thread pool; memory raising lives here
  submit.py         idempotent workflow submission
  monitor.py        the poll loop and outcome classification
  diagnosis.py      why a failed workflow failed (out of memory or not)
  diagnoser.py      reads the failed nodes from CUBE and classifies them
  memory.py         memory parsing and how much to raise
  cube_client.py    the single CUBE client; reads are retried, writes are not
  pipelines.py      nodes_info building and strict overrides
  state.py cache.py progress file, per-row records / finding earlier attempts in CUBE
  notifications.py  events, the console channel and the routing manager
  channels.py       the email channel through pl-notification
tests/              pytest suite with a fake CUBE (tests/fakes.py)
```

**Why a package, not one file.** The code is split by job so each part can be tested without ChRIS. Only
`cli.py` needs `chris_plugin`; everything else is plain Python.

**Tests.** `pytest` runs about 190 tests against a fake CUBE, with no network and no Docker. They cover CSV parsing,
idempotent submission, the retry rules, the memory raise (including where it must stop), caching and re-runs,
the notification text, and a smoke test of the command line. When you change behaviour, add a test that fails
without the change.

**Running against a real CUBE during development.** Start a local CUBE, register a small pipeline with a couple of
nodes, then run `orchestrate` with `--CUBEurl`, `--CUBEtoken`, `--pluginInstanceID` and a two-row CSV.

**Adding a way to read a different CSV layout.** Mappings belong in `rows.py:load_jobs`. A new layout only has to
produce `Job` objects (a key, an index, a label and per-node overrides).

**Continuous integration.** `.github/workflows/ci.yml` runs the tests in the container on every push and pull
request, and builds and publishes the image on pushes to `main` and on version tags.

## Building and registering in CUBE

**Build and publish the image.** CUBE has to be able to pull it, so use a registry:

```shell
docker build -t docker.io/fnndsc/pl-orchestrate:0.1.0 .
docker push docker.io/fnndsc/pl-orchestrate:0.1.0
```

**Generate the plugin description:**

```shell
docker run --rm docker.io/fnndsc/pl-orchestrate:0.1.0 \
    chris_plugin_info --dock-image docker.io/fnndsc/pl-orchestrate:0.1.0 orchestrate > pl-orchestrate.json
```

Use the full registry name and a version tag. Naming the plugin `orchestrate` matters when the machine has other
ChRIS plugins installed, because `chris_plugin_info` otherwise asks which one you mean.

**Register it.** Either use `plugin2cube`, which pulls the image from the registry, or upload
`pl-orchestrate.json` through CUBE's admin interface, naming the compute environment that will run it. Check your
CUBE version's documentation for the exact steps.

An image that only exists on your machine cannot be pulled by `plugin2cube`. Push it to a registry (Docker Hub,
ghcr.io or a local `registry:2`) first.

The package must contain exactly one `@chris_plugin` entry point. A second one makes `chris_plugin_info` fail.

## Troubleshooting

| What you see | Why, and what to do |
|---|---|
| **More workflows than CSV rows** | The CSV has more rows than you thought, or other CSV files sit in the input directory. Check `find <input> -name '*.csv'` and the `label` column of `results.csv`; narrow the input with `--pattern input.csv`. Cancel the extra workflows in CUBE. |
| **`pipeline has no piping titled ...` or `... has no parameter ...`** | A node title or parameter in `--searchParam`, `--columnMap` or `--pipelineParams` does not match the pipeline. The message lists the valid names. |
| **The `Search_` columns are ignored** | You did not pass `--searchParam`. Without it, `Search_` columns only identify the row and never reach the pipeline. |
| **A tab-separated file looks like one column** | The delimiter is detected from the header line. Make sure the header line contains the separators. Re-save the file from your spreadsheet as CSV. |
| **`not valid UTF-8`** | A pasted character such as a smart quote or a symbol from Word or email. Open the file in a plain text editor, fix it and save as UTF-8. The message gives the byte offset. |
| **`wrong number of columns`** | An unquoted comma inside a cell, or a missing field. The message gives the line. |
| **`names the column ..., which is not in its header`** | `--skipColumn` or `--columnMap` names a column the file does not have, usually a typo or different capitalisation. The message lists the columns it does have. |
| **`skipped N blank row(s)` in the log** | Rows with every cell empty, usually left by a spreadsheet, were ignored. The log gives their line numbers. If you did not expect blank rows, check the file. |
| **`must be at least 1` and similar** | A numeric option has a value that cannot work, such as `--maxRetries 0` or `--memoryFactor 0.5`. Nothing was submitted. |
| **`... is above the plugin's maximum`** | A `--pipelineMemory` value is outside what its plugin allows. Nothing was submitted. |
| **`every Search_ column is blank`** | A row would query without any filter. Fill at least one search column or mark the row in the skip column. |
| **`Connection timed out` while scheduling** | Usually transient. The plugin retries on its own. If rows still fail, add the plugin again to the same data node; finished rows are cached. |
| **Permission errors, or no output files** | The destination folders (for example `Dicom path`) must be world-writable under `/neuro`, otherwise the pipeline cannot push data there. |
| **Cannot query or retrieve from PACS** | Your account probably lacks PACS access. Ask for the `pacs_users` group, as described in the tutorial. |
| **`401` or `403`** | The token is missing, expired or not allowed to use the pipeline. |
| **Exit code 2 and nothing submitted** | Setup failed. The first error in the log says why; no workflow was created. |
| **A memory failure was not raised** | The runtime's out-of-memory signal was not in the job logs CUBE returned, or the node was already at the plugin's maximum. See `message` in `results.csv`. |
| **`pull access denied` when registering** | `plugin2cube` pulls the image from a registry. A locally built image has to be pushed first. |
| **`Found multiple ChRIS plugin distributions`** | `chris_plugin_info` found several plugins installed. Pass the name `orchestrate` as the last argument, or run it inside the container. |

## License

MIT. See [LICENSE](LICENSE).