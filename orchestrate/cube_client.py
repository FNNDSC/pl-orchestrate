"""A single CUBE REST client (replaces pl-dyanon's duplicated Pipeline/Runnable/Notification).

Retry policy lives *here* and is deliberately asymmetric:

* GET requests are idempotent: retried with exponential backoff on ``TransientError`` only.
* POST requests are attempted exactly once. A POST that times out may or may not have
  created something on the server, so deciding whether to repeat it is the job of
  ``submit.WorkflowSubmitter``, which can check for what was already created.
"""

from __future__ import annotations

import copy
import json
import re
import threading
from dataclasses import dataclass, field
from typing import Any, Optional
from urllib.parse import urlencode

import requests
from tenacity import (
    Retrying,
    retry_if_exception_type,
    stop_after_attempt,
    wait_exponential,
)

from .errors import NotFoundError, PermanentError, TransientError
from .memory import to_mi
from .pipelines import compute_nodes_info, parse_tag

TRANSIENT_STATUS = {408, 425, 429}
FAILED_INSTANCE_STATUSES = {"finishedWithError", "cancelled"}


def flatten(item: dict) -> dict:
    """Collection+JSON item -> plain dict of its data fields."""
    return {f["name"]: f.get("value") for f in item.get("data", [])}


def _to_id(value: Any) -> Optional[int]:
    """Accept an int, a numeric string, or a resource URL ending in the id."""
    if value is None:
        return None
    if isinstance(value, int):
        return value
    match = re.search(r"(\d+)/?$", str(value).strip())
    return int(match.group(1)) if match else None


@dataclass
class PipingInfo:
    """One node of a pipeline as CUBE describes it (``/pipelines/<id>/pipings/``)."""
    id: int
    plugin_id: Optional[int] = None
    memory_limit_mi: Optional[int] = None
    previous_id: Optional[int] = None   # the piping above it; None for the pipeline's first node


@dataclass
class PipelineDef:
    id: int
    total_pipings: int
    nodes_info: list
    pipings: dict[str, PipingInfo] = field(default_factory=dict)  # by piping title

    def fresh_nodes_info(self) -> list:
        """A private copy. The definition is cached and shared across jobs, so callers
        must never mutate ``nodes_info`` directly."""
        return copy.deepcopy(self.nodes_info)


@dataclass
class WorkflowCounters:
    """How many of a workflow's nodes are in each state, as CUBE counts them.

    CUBE reports one ``<state>_jobs`` field per state (created, waiting, copying, started,
    uploading, finished, ...). ``other`` holds every state not named here, so ``total`` is
    the number of nodes that still exist whatever states CUBE has: listing the states by
    hand made a node that was copying or uploading look as if it had been deleted.
    """
    finished: int = 0
    errored: int = 0
    cancelled: int = 0
    created: int = 0
    waiting: int = 0
    scheduled: int = 0
    started: int = 0
    registering: int = 0
    other: int = 0

    NAMED = ("finished", "errored", "cancelled", "created", "waiting", "scheduled",
             "started", "registering")

    @classmethod
    def from_fields(cls, fields: dict) -> "WorkflowCounters":
        """Build from a workflow's flattened fields: every ``*_jobs`` value is counted."""
        counts = {k[: -len("_jobs")]: int(v or 0) for k, v in fields.items()
                  if k.endswith("_jobs") and isinstance(v, (int, float, str))
                  and str(v).lstrip("-").isdigit()}
        named = {n: counts.pop(n, 0) for n in cls.NAMED}
        return cls(**named, other=sum(counts.values()))

    @property
    def total(self) -> int:
        return sum(getattr(self, n) for n in self.NAMED) + self.other

    @property
    def failed(self) -> bool:
        return self.errored > 0 or self.cancelled > 0


def _version_key(version) -> tuple:
    """Order versions such as ``0.9.1`` < ``0.10.0``; anything unparsable sorts first."""
    return tuple(int(p) if p.isdigit() else -1 for p in str(version or "").split("."))


class CubeClient:
    def __init__(self, url: str, token: str, timeout: float = 30.0, get_attempts: int = 5,
                 get_wait=None, session=None):
        self.api_base = url.rstrip("/")
        self.timeout = timeout
        self.get_attempts = get_attempts
        self._get_wait = get_wait or wait_exponential(multiplier=1, min=2, max=10)
        self._session = session or requests.Session()
        self._headers = {"Content-Type": "application/json", "Authorization": f"Token {token}"}
        self._pipeline_cache: dict[str, PipelineDef] = {}
        self._pipeline_lock = threading.Lock()
        self._plugin_limits: dict[int, dict] = {}
        self._plugin_lock = threading.Lock()

    # ------------------------------------------------------------------ transport
    def _request(self, method: str, endpoint: str, **kwargs) -> Any:
        url = f"{self.api_base}{endpoint}"
        try:
            resp = self._session.request(method, url, headers=self._headers,
                                         timeout=self.timeout, **kwargs)
        except (requests.Timeout, requests.ConnectionError) as ex:
            raise TransientError(f"{method} {endpoint}: {type(ex).__name__}: {ex}") from ex
        except requests.RequestException as ex:
            raise PermanentError(f"{method} {endpoint}: {type(ex).__name__}: {ex}") from ex

        code = resp.status_code
        if code >= 500 or code in TRANSIENT_STATUS:
            raise TransientError(f"{method} {endpoint}: HTTP {code}")
        if code == 404:
            raise NotFoundError(f"{method} {endpoint}: HTTP 404")
        if code >= 400:
            raise PermanentError(f"{method} {endpoint}: HTTP {code}: {resp.text[:200]}")
        try:
            return resp.json()
        except ValueError:
            return resp.text

    @staticmethod
    def _items(payload: Any) -> list:
        if isinstance(payload, dict):
            return payload.get("collection", {}).get("items", [])
        return []

    def get(self, endpoint: str) -> Any:
        """GET with retries on transient errors only."""
        result = None
        for attempt in Retrying(
            retry=retry_if_exception_type(TransientError),
            stop=stop_after_attempt(self.get_attempts),
            wait=self._get_wait,
            reraise=True,
        ):
            with attempt:
                result = self._request("GET", endpoint)
        return result

    def get_items(self, endpoint: str) -> list:
        return self._items(self.get(endpoint))

    def post(self, endpoint: str, json_body: dict) -> list:
        """POST exactly once. Never retried here (see module docstring)."""
        return self._items(self._request("POST", endpoint, json=json_body))

    # ------------------------------------------------------------------ queries
    def health_check(self) -> None:
        self.get("/")

    def get_pipeline_def(self, name: str) -> PipelineDef:
        """Look up a pipeline once per process; later calls hit the in-memory cache."""
        with self._pipeline_lock:
            cached = self._pipeline_cache.get(name)
            if cached is not None:
                return cached
            pipeline_id = self._find_pipeline_id(name)
            piping_items = [flatten(i) for i in
                            self.get_items(f"/pipelines/{pipeline_id}/pipings/?limit=1000")]
            pipings = {
                p["title"]: PipingInfo(id=_to_id(p.get("id")),
                                       plugin_id=_to_id(p.get("plugin_id")),
                                       memory_limit_mi=to_mi(p.get("memory_limit")),
                                       previous_id=_to_id(p.get("previous_id")))
                for p in piping_items if p.get("title")
            }
            params = [flatten(i) for i in
                      self.get_items(f"/pipelines/{pipeline_id}/parameters/?limit=1000")]
            definition = PipelineDef(pipeline_id, len(piping_items),
                                     compute_nodes_info(params), pipings)
            self._pipeline_cache[name] = definition
            return definition

    def get_plugin_limits(self, plugin_id: int) -> dict:
        """``{"min_memory_limit": MiB|None, "max_memory_limit": MiB|None}``, fetched once.

        The plugin's maximum is the hard ceiling CUBE enforces on a node's memory_limit.
        """
        with self._plugin_lock:
            cached = self._plugin_limits.get(plugin_id)
            if cached is not None:
                return cached
            items = self.get_items(f"/plugins/{plugin_id}/")
            f = flatten(items[0]) if items else {}
            limits = {"min_memory_limit": to_mi(f.get("min_memory_limit")),
                      "max_memory_limit": to_mi(f.get("max_memory_limit"))}
            self._plugin_limits[plugin_id] = limits
            return limits


    def _find_pipeline_id(self, name: str) -> int:
        # name_exact, not name: the latter is a substring search that returns one page of 10,
        # so the pipeline wanted could be on a page that is never read.
        query = urlencode({"name_exact": name, "limit": 100})
        found = [flatten(i) for i in self.get_items(f"/pipelines/search/?{query}")]
        candidates = [f for f in found if f.get("name") == name]
        if len(candidates) == 1:
            return int(candidates[0]["id"])
        if not candidates:
            raise PermanentError(f"no pipeline named {name!r}")
        raise PermanentError(f"pipeline name {name!r} is ambiguous: ids "
                             f"{[c.get('id') for c in candidates]}")

    def find_workflow_ids(self, previous_id: int, title: str) -> set[int]:
        """IDs of the workflows whose first node sits under ``previous_id`` with exactly
        this instance title.

        ``GET /pipelines/<id>/workflows/`` cannot be used for this: it lists the pipeline's
        workflows of every user and every feed, and the anchor is not a readable field of
        it. Plugin instances can be searched by ``previous_id`` and ``title`` and carry
        their ``workflow_id``. CUBE's title filter matches substrings, so the exact
        comparison is made here (the same lookup pl-dymap uses to find its children).
        """
        query = urlencode({"previous_id": previous_id, "title": title, "limit": 1000})
        ids: set[int] = set()
        for item in self.get_items(f"/plugins/instances/search/?{query}"):
            f = flatten(item)
            if f.get("title") != title or _to_id(f.get("previous_id")) != int(previous_id):
                continue
            wid = _to_id(f.get("workflow_id"))
            if wid is not None:
                ids.add(wid)
        return ids

    def find_row_workflows(self, previous_id: int, key: str) -> dict[int, int]:
        """``{attempt: workflow id}`` of every workflow this plugin submitted for the CSV
        row ``key`` under ``previous_id``, found by the title of its first node.

        CUBE's title filter matches substrings, so each hit is parsed and compared exactly.
        If an attempt has more than one workflow (a POST that landed late), the oldest wins.
        """
        query = urlencode({"previous_id": previous_id, "title": f"[orch-{key}.a", "limit": 1000})
        found: dict[int, int] = {}
        for item in self.get_items(f"/plugins/instances/search/?{query}"):
            f = flatten(item)
            tag = parse_tag(f.get("title") or "")
            wid = _to_id(f.get("workflow_id"))
            if (tag is None or tag[0] != key or wid is None
                    or _to_id(f.get("previous_id")) != int(previous_id)):
                continue
            found[tag[1]] = min(wid, found.get(tag[1], wid))
        return found

    def post_workflow(self, pipeline_id: int, previous_id: int, nodes_info: list,
                      title: str = "") -> int:
        payload = {"previous_plugin_inst_id": previous_id, "nodes_info": json.dumps(nodes_info)}
        if title:
            payload["title"] = title
        for item in self.post(f"/pipelines/{pipeline_id}/workflows/", payload):
            wid = _to_id(flatten(item).get("id"))
            if wid is not None:
                return wid
        # The server answered but we cannot tell what it created: let the submitter
        # reconcile instead of guessing.
        raise TransientError("workflow POST succeeded but response carried no id")

    def get_workflow_counters(self, workflow_id: int) -> WorkflowCounters:
        items = self.get_items(f"/pipelines/workflows/{workflow_id}/")
        return WorkflowCounters.from_fields(flatten(items[0]) if items else {})

    def get_workflow_instances(self, workflow_id: int) -> list[dict]:
        return [flatten(i) for i in self.get_items(
            f"/pipelines/workflows/{workflow_id}/plugininstances/?limit=1000")]

    def get_leaf_node(self, workflow_id: int) -> Optional[int]:
        """Highest plugin-instance id in the workflow (same convention as pl-dyanon)."""
        ids = [_to_id(i.get("id")) for i in self.get_workflow_instances(workflow_id)]
        ids = [i for i in ids if i is not None]
        return max(ids) if ids else None

    def get_failed_instances(self, workflow_id: int) -> list[dict]:
        """Which nodes failed and why. Only fields CUBE returns are included."""
        keep = ("id", "title", "plugin_name", "status", "summary", "error_code",
                "memory_limit")
        return [{k: i[k] for k in keep if k in i}
                for i in self.get_workflow_instances(workflow_id)
                if i.get("status") in FAILED_INSTANCE_STATUSES]

    def create_plugin_instance(self, plugin_name: str, params: dict,
                               version: Optional[str] = None) -> int:
        query = {"name_exact": plugin_name, "limit": 100}
        if version:
            query["version"] = version
        found = [f for f in (flatten(i) for i in
                             self.get_items(f"/plugins/search/?{urlencode(query)}"))
                 if f.get("name") == plugin_name and (not version or f.get("version") == version)]
        if not found:
            raise PermanentError(f"no plugin named {plugin_name!r}"
                                 + (f" version {version!r}" if version else ""))
        newest = max(found, key=lambda f: (_version_key(f.get("version")), int(f["id"])))
        for item in self.post(f"/plugins/{newest['id']}/instances/", params):
            iid = _to_id(flatten(item).get("id"))
            if iid is not None:
                return iid
        raise TransientError(f"plugin {plugin_name} instance created but id missing")
