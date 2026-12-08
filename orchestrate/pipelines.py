"""Pure helpers for building CUBE ``nodes_info`` payloads.

Adapted from pl-dyanon's ``pipeline.py`` (same behaviour for building the payload),
with two deliberate differences:

* Overrides must match a piping title *exactly* and a parameter that exists. A typo in a
  CSV header now fails fast with a clear message instead of being silently ignored
  (pl-dyanon matched titles by substring and ignored unknown parameters).
* Nothing here mutates shared state: callers pass a fresh copy per job.
"""

from __future__ import annotations

from typing import Any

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
