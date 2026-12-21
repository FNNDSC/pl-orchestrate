"""Pure helpers for building CUBE ``nodes_info`` payloads.

Adapted from pl-dyanon's ``pipeline.py`` (same behaviour for building the payload),
with two deliberate differences:

* Overrides must match a piping title *exactly* and a parameter that exists. A typo in a
  CSV header now fails fast with a clear message instead of being silently ignored
  (pl-dyanon matched titles by substring and ignored unknown parameters).
* Nothing here mutates shared state: callers pass a fresh copy per job.
"""

from __future__ import annotations

import re
from typing import Any, Optional

from .errors import PermanentError


def compute_nodes_info(parameters: list[dict]) -> list[dict]:
    """Build the ``nodes_info`` structure from a pipeline's flattened parameter rows.

    Like pl-dyanon, only pipings that have at least one parameter row appear in the
    result. Verify against your CUBE version if a pipeline has parameterless pipings.
    """
    pipings: dict[Any, dict] = {}
    for p in parameters:
        entry = pipings.setdefault(
            p["plugin_piping_id"],
            {
                "piping_id": p["plugin_piping_id"],
                "previous_piping_id": p["previous_plugin_piping_id"],
                "title": p["plugin_piping_title"],
                "plugin_parameter_defaults": [],
            },
        )
        entry["plugin_parameter_defaults"].append(
            {"name": p["param_name"], "default": p["value"]}
        )
    return list(pipings.values())


def apply_resources(nodes_info: list[dict], memory_mi: dict[str, int], pipings: dict) -> list[dict]:
    """Set a per-node ``memory_limit`` (MiB) in ``nodes_info`` (in place) and return it.

    CUBE accepts ``memory_limit`` on each ``nodes_info`` entry (workflows/_types.py,
    ``GivenNodeInfo``) and checks it against the plugin's min/max. A node that has no
    entry yet (a piping without parameters) gets a minimal one; CUBE fills in the rest.
    """
    by_title = {node["title"]: node for node in nodes_info}
    for title, mem in memory_mi.items():
        node = by_title.get(title)
        if node is None:
            info = pipings.get(title)
            if info is None:
                raise PermanentError(
                    f"pipeline has no piping titled {title!r}; available: {sorted(pipings)}")
            node = {"piping_id": info.id, "title": title, "plugin_parameter_defaults": []}
            nodes_info.append(node)
            by_title[title] = node
        node["memory_limit"] = int(mem)
    return nodes_info


def apply_overrides(nodes_info: list[dict], overrides: dict[str, dict[str, Any]]) -> list[dict]:
    """Set parameter defaults in ``nodes_info`` (in place) and return it.

    ``overrides`` maps piping title -> {parameter name -> value}.
    """
    by_title = {node["title"]: node for node in nodes_info}
    for title, params in overrides.items():
        node = by_title.get(title)
        if node is None:
            raise PermanentError(
                f"pipeline has no piping titled {title!r}; available: {sorted(by_title)}"
            )
        defaults = {d["name"]: d for d in node["plugin_parameter_defaults"]}
        for name, value in params.items():
            if name not in defaults:
                raise PermanentError(
                    f"piping {title!r} has no parameter {name!r}; available: {sorted(defaults)}"
                )
            defaults[name]["default"] = value
    return nodes_info


# ---------------------------------------------------------------------- finding our workflow
# The first node of every workflow this plugin submits gets an instance title that says
# which CSV row and which attempt it is: ``PACS-query [orch-<row key>.a<attempt>]``.
# CUBE keeps that title, so the plugin can find its own earlier work in CUBE itself:
#
# * after a timed-out POST: is there a workflow with exactly this title under our anchor?
#   (then the POST did land; adopt it instead of posting again);
# * on a re-run: which attempts exist for this row, and in what state are they?
#   (then reuse, resume or submit the next attempt).
#
# Nothing has to be carried from one run to the next in files, so a re-run does not depend
# on the earlier orchestrate node: CUBE cancels every child of a node that finished with an
# error, which is exactly the node a re-run is needed after.
_TAG_RE = re.compile(r" \[orch-(?P<key>[0-9a-f]{16}(?:-\d+)?)\.a(?P<attempt>\d+)\]$")
MAX_TITLE = 100   # CUBE's limit for a plugin instance title


def tag_text(key: str, attempt: int) -> str:
    return f"orch-{key}.a{attempt}"


def tagged_title(piping_title: str, key: str, attempt: int) -> str:
    """``"PACS-query"`` -> ``"PACS-query [orch-1a2b3c4d5e6f7a8b.a1]"``.

    A piping title too long for CUBE's limit is cut; ``resolve_piping_title`` maps it back.
    """
    suffix = f" [{tag_text(key, attempt)}]"
    return piping_title[: MAX_TITLE - len(suffix)] + suffix


def parse_tag(instance_title: str) -> Optional[tuple[str, int]]:
    """``(row key, attempt)`` of a title made by ``tagged_title``, else None."""
    m = _TAG_RE.search(instance_title or "")
    return (m.group("key"), int(m.group("attempt"))) if m else None


def base_title(instance_title: str) -> str:
    """Undo ``tagged_title``: the (possibly cut) piping title an instance title stands for."""
    return _TAG_RE.sub("", instance_title or "")


def resolve_piping_title(instance_title: str, pipings: dict) -> Optional[str]:
    """The pipeline node an instance title stands for, even when its title was cut to make
    room for the tag. None when it matches no node, or more than one."""
    base = base_title(instance_title)
    if base in pipings:
        return base
    cut = [t for t in pipings if base and t.startswith(base)]
    return cut[0] if len(cut) == 1 else None


def tag_first_node(nodes_info: list[dict], pipings: dict, key: str,
                   attempt: int) -> tuple[list[dict], str]:
    """Copy ``nodes_info`` with the pipeline's first node retitled by ``tagged_title``.

    Returns the copy and the exact title to search for. The first node is added (with no
    parameters) when ``nodes_info`` leaves it out, as it does for a node without parameters.
    """
    nodes = [dict(n) for n in nodes_info]
    firsts = [n for n in nodes if n.get("previous_piping_id") is None
              and "previous_piping_id" in n]
    if len(firsts) == 1:
        node = firsts[0]
    else:
        roots = [t for t, p in pipings.items() if p.previous_id is None]
        if len(roots) != 1:
            raise PermanentError(
                "cannot tell which node is the first of the pipeline; "
                f"candidates: {sorted(roots) or sorted(pipings)}")
        title = roots[0]
        node = next((n for n in nodes if n.get("title") == title), None)
        if node is None:
            node = {"piping_id": pipings[title].id, "title": title,
                    "plugin_parameter_defaults": []}
            nodes.append(node)
    node["title"] = tagged_title(node["title"], key, attempt)
    return nodes, node["title"]
