"""In-memory stand-ins for CUBE used by the tests."""

import threading

from orchestrate.cube_client import PipelineDef, PipingInfo, WorkflowCounters
from orchestrate.errors import NotFoundError, PermanentError, TransientError
from orchestrate.pipelines import parse_tag

NODES = [
    {"piping_id": 1, "previous_piping_id": None, "title": "PACS-query",
     "plugin_parameter_defaults": [{"name": "PACSdirective", "default": None},
                                   {"name": "src_ip", "default": "1.2.3.4"}]},
    {"piping_id": 2, "previous_piping_id": 1, "title": "PACS-retrieve",
     "plugin_parameter_defaults": [{"name": "inputJSONfile", "default": "search_results.json"}]},
    {"piping_id": 3, "previous_piping_id": 2, "title": "verify-registration",
     "plugin_parameter_defaults": [{"name": "recipients", "default": ""}]},
]


PIPINGS = {
    "PACS-query": PipingInfo(id=1, plugin_id=11, memory_limit_mi=1024, previous_id=None),
    "PACS-retrieve": PipingInfo(id=2, plugin_id=12, memory_limit_mi=1024, previous_id=1),
    "verify-registration": PipingInfo(id=3, plugin_id=13, memory_limit_mi=2048, previous_id=2),
}
DEFAULT_FAILED = [{"id": 9, "title": "PACS-retrieve", "status": "finishedWithError",
                   "error_code": "CODE01"}]


def failed_node(title="verify-registration", memory=2048, logs="Traceback ...", code="",
                status="finishedWithError", node_id=3):
    """A failed instance as CUBE reports it, with the job logs under summary.compute.return."""
    return {"id": node_id, "title": title, "status": status, "error_code": code,
            "memory_limit": memory,
            "summary": {"compute": {"return": {"job_status": status, "job_logs": logs}}}}


def oom_node(memory=2048, title="verify-registration", node_id=3):
    return failed_node(title, memory, logs="processing series 4/9\nOOMKilled", node_id=node_id)


def done(n=3):
    return WorkflowCounters(finished=n)


def running(finished=1, total=3):
    return WorkflowCounters(finished=finished, started=total - finished)


def copying(finished=1, total=3):
    """A node CUBE counts as copying or uploading, which no named state covers."""
    return WorkflowCounters(finished=finished, started=1, other=total - finished - 1)


def errored(n=3):
    return WorkflowCounters(finished=1, errored=1, cancelled=n - 2)


class FakeCube:
    """Scriptable CUBE.

    post_script: one entry per POST attempt, consumed in order, default "ok":
      "ok"             -> workflow created, id returned
      "timeout_lost"   -> TransientError, nothing created
      "timeout_landed" -> TransientError, but the workflow WAS created (the dangerous case)
      "permanent"      -> PermanentError
    workflow_script: list of counter sequences handed to new workflows in creation order;
      each sequence's last value repeats forever.
    """

    def __init__(self, post_script=None, workflow_script=None, total=3):
        self.pipeline = PipelineDef(id=7, total_pipings=total, nodes_info=NODES,
                                    pipings=dict(PIPINGS))
        self.failure_script = []   # failed instances for each created workflow, in order
        self.limits = {}           # plugin id -> {"max_memory_limit": MiB}
        self.post_script = list(post_script or [])
        self.workflow_script = list(workflow_script or [])
        self.lock = threading.Lock()
        self.workflows = {}      # id -> {"anchor", "script", "nodes_info"}
        self.deleted = set()
        self.posts = 0
        self.pipeline_lookups = 0
        self.poll_failures = 0   # number of upcoming transient poll errors
        self.list_failures = 0   # number of upcoming transient list errors
        self._next_id = 100

    def health_check(self):
        return None

    def get_pipeline_def(self, name):
        self.pipeline_lookups += 1
        if name != "good-pipeline":
            raise PermanentError(f"no pipeline named {name!r}")
        return self.pipeline

    def find_workflow_ids(self, previous_id, title):
        """What the real client returns: workflows whose first node sits under
        ``previous_id`` with exactly this title. Like CUBE, the workflows of every user and
        every feed exist side by side; only the title and the anchor tell them apart."""
        with self.lock:
            if self.list_failures:
                self.list_failures -= 1
                raise TransientError("list failed")
            return {i for i, w in self.workflows.items()
                    if w["anchor"] == previous_id and w["root_title"] == title
                    and i not in self.deleted}

    def find_row_workflows(self, previous_id, key):
        """``{attempt: workflow id}`` of the workflows tagged for this row under the anchor."""
        with self.lock:
            if self.list_failures:
                self.list_failures -= 1
                raise TransientError("list failed")
            found = {}
            for wid, w in sorted(self.workflows.items()):
                tag = parse_tag(w["root_title"])
                if (w["anchor"] == previous_id and tag and tag[0] == key
                        and wid not in self.deleted):
                    found.setdefault(tag[1], wid)
            return found

    def _create(self, previous_id, nodes_info, root_title=None):
        self._next_id += 1
        script = self.workflow_script.pop(0) if self.workflow_script else [done()]
        failed = self.failure_script.pop(0) if self.failure_script else DEFAULT_FAILED
        if root_title is None:   # the first node's instance title, as sent in nodes_info
            root_title = next((n["title"] for n in nodes_info
                               if n.get("previous_piping_id", 0) is None), "")
        self.workflows[self._next_id] = {"anchor": previous_id, "script": list(script),
                                         "nodes_info": nodes_info, "failed": failed,
                                         "root_title": root_title}
        return self._next_id

    def post_workflow(self, pipeline_id, previous_id, nodes_info, title=""):
        with self.lock:
            self.posts += 1
            action = self.post_script.pop(0) if self.post_script else "ok"
            if action == "permanent":
                raise PermanentError("HTTP 403")
            if action == "timeout_lost":
                raise TransientError("timed out")
            wid = self._create(previous_id, nodes_info)
            if action == "timeout_landed":
                raise TransientError("timed out after server accepted")
            return wid

    def get_workflow_counters(self, workflow_id):
        with self.lock:
            if workflow_id in self.deleted or workflow_id not in self.workflows:
                raise NotFoundError("gone")
            if self.poll_failures:
                self.poll_failures -= 1
                raise TransientError("poll failed")
            script = self.workflows[workflow_id]["script"]
            return script.pop(0) if len(script) > 1 else script[0]

    def get_failed_instances(self, workflow_id):
        return self.workflows[workflow_id]["failed"]

    def get_plugin_limits(self, plugin_id):
        return self.limits.get(plugin_id, {"min_memory_limit": None, "max_memory_limit": None})

    def get_leaf_node(self, workflow_id):
        return workflow_id * 10


class FakeClock:
    """Time only moves when someone sleeps, so timeouts are deterministic and instant."""

    def __init__(self):
        self.now = 0.0
        self.sleeps = []

    def monotonic(self):
        return self.now

    def sleep(self, seconds):
        self.sleeps.append(seconds)
        self.now += seconds


class FakeResponse:
    def __init__(self, status=200, payload=None, text=""):
        self.status_code = status
        self._payload = payload
        self.text = text

    def json(self):
        if self._payload is None:
            raise ValueError("no json")
        return self._payload


class FakeSession:
    """Plays back queued responses/exceptions for CubeClient transport tests."""

    def __init__(self, *queue):
        self.queue = list(queue)
        self.calls = []

    def request(self, method, url, **kwargs):
        self.calls.append((method, url))
        item = self.queue.pop(0)
        if isinstance(item, BaseException):
            raise item
        return item


def row_key(i=0):
    """A CSV row key as the plugin makes them (16 hex characters)."""
    return f"{i:016x}"


def earlier_workflow(cube, key, attempt, script, anchor=1, failed=None):
    """A workflow an earlier run submitted for CSV row ``key``, as CUBE shows it now."""
    from orchestrate.pipelines import tagged_title
    saved, saved_failures = cube.workflow_script, cube.failure_script
    cube.workflow_script = [script]
    cube.failure_script = [failed] if failed is not None else []
    try:
        return cube._create(anchor, [], root_title=tagged_title("PACS-query", key, attempt))
    finally:
        cube.workflow_script, cube.failure_script = saved, saved_failures


def titles(cube):
    """Instance title of the first node of every workflow, by workflow id."""
    return {wid: w["root_title"] for wid, w in sorted(cube.workflows.items())}
