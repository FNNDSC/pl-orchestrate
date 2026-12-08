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
from .pipelines import compute_nodes_info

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
    finished: int = 0
    errored: int = 0
    cancelled: int = 0
    created: int = 0
    waiting: int = 0
    scheduled: int = 0
    started: int = 0
    registering: int = 0

    @property
    def total(self) -> int:
        return (self.finished + self.errored + self.cancelled + self.created
                + self.waiting + self.scheduled + self.started + self.registering)

    @property
    def failed(self) -> bool:
        return self.errored > 0 or self.cancelled > 0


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
                                       memory_limit_mi=to_mi(p.get("memory_limit")))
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
        items = self.get_items(f"/pipelines/search/?{urlencode({'name': name})}")
        found = [flatten(i) for i in items]
        exact = [f for f in found if f.get("name") == name]
        candidates = exact or found
        if len(candidates) == 1:
            return int(candidates[0]["id"])
        if not candidates:
            raise PermanentError(f"no pipeline named {name!r}")
        raise PermanentError(
            f"pipeline name {name!r} is ambiguous: {[c.get('name') for c in candidates]}")

    def list_workflow_ids(self, pipeline_id: int, previous_id: int) -> set[int]:
        """IDs of existing workflows of ``pipeline_id`` anchored at ``previous_id``.

        ASSUMPTION to verify on your CUBE: ``GET /pipelines/<id>/workflows/`` lists
        workflows and exposes the anchor as ``previous_plugin_inst_id`` (or
        ``previous_plugin_inst``). If neither field is present the anchor filter is
        skipped; this stays correct because the submitter only compares before/after
        snapshots of this same list.
        """
        ids: set[int] = set()
        for item in self.get_items(f"/pipelines/{pipeline_id}/workflows/?limit=1000"):
            fields = flatten(item)
            anchor = _to_id(fields.get("previous_plugin_inst_id",
                                       fields.get("previous_plugin_inst")))
            if anchor is not None and anchor != int(previous_id):
                continue
            wid = _to_id(fields.get("id"))
            if wid is not None:
                ids.add(wid)
        return ids

    def post_workflow(self, pipeline_id: int, previous_id: int, nodes_info: list) -> int:
        payload = {"previous_plugin_inst_id": previous_id, "nodes_info": json.dumps(nodes_info)}
        for item in self.post(f"/pipelines/{pipeline_id}/workflows/", payload):
            wid = _to_id(flatten(item).get("id"))
            if wid is not None:
                return wid
        # The server answered but we cannot tell what it created: let the submitter
        # reconcile instead of guessing.
        raise TransientError("workflow POST succeeded but response carried no id")

    def get_workflow_counters(self, workflow_id: int) -> WorkflowCounters:
        items = self.get_items(f"/pipelines/workflows/{workflow_id}/")
        f = flatten(items[0]) if items else {}
        return WorkflowCounters(
            finished=f.get("finished_jobs") or 0,
            errored=f.get("errored_jobs") or 0,
            cancelled=f.get("cancelled_jobs") or 0,
            created=f.get("created_jobs") or 0,
            waiting=f.get("waiting_jobs") or 0,
            scheduled=f.get("scheduled_jobs") or 0,
            started=f.get("started_jobs") or 0,
            registering=f.get("registering_jobs") or 0,
        )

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
        query = {"name": plugin_name}
        if version:
            query["version"] = version
        found = [flatten(i) for i in self.get_items(f"/plugins/search/?{urlencode(query)}")]
        if not found:
            raise PermanentError(f"no plugin found matching {query}")
        for item in self.post(f"/plugins/{found[0]['id']}/instances/", params):
            iid = _to_id(flatten(item).get("id"))
            if iid is not None:
                return iid
        raise TransientError(f"plugin {plugin_name} instance created but id missing")
