"""Memory units and the escalation rule.

CUBE stores memory limits as integer MiB and accepts either an int or ``"<n>Mi"`` /
``"<n>Gi"`` (``plugins/fields.py: MemoryInt``). A per-node ``memory_limit`` in a workflow's
``nodes_info`` is validated against the plugin's ``min_memory_limit``/``max_memory_limit``,
so escalation must stop at the plugin's maximum or the whole POST is rejected.
"""

from __future__ import annotations

import math
from typing import Any, Optional

from .errors import PermanentError

ROUND_TO_MI = 256


def to_mi(value: Any) -> Optional[int]:
    """Parse ``2048``, ``"2048"``, ``"512Mi"`` or ``"2Gi"`` into MiB; None stays None."""
    if value is None or value == "":
        return None
    if isinstance(value, bool):
        raise PermanentError(f"invalid memory value {value!r}")
    if isinstance(value, int):
        mi = value
    else:
        text = str(value).strip()
        try:
            if text.endswith("Gi"):
                mi = int(text[:-2]) * 1024
            elif text.endswith("Mi"):
                mi = int(text[:-2])
            else:
                mi = int(text)
        except ValueError:
            raise PermanentError(
                f"invalid memory value {value!r}; use an integer MiB, '512Mi' or '2Gi'") from None
    if mi <= 0:
        raise PermanentError(f"memory must be positive, got {value!r}")
    return mi


def next_memory(current_mi: int, factor: float, step_mi: int,
                cap_mi: Optional[int]) -> Optional[int]:
    """The next memory limit to try, or None if there is no room to grow.

    Grows by ``factor`` but by at least ``step_mi`` (so tiny limits do not crawl), rounds
    up to a multiple of 256Mi, and never exceeds ``cap_mi``.
    """
    wanted = max(math.ceil(current_mi * factor), current_mi + step_mi)
    wanted = math.ceil(wanted / ROUND_TO_MI) * ROUND_TO_MI
    if cap_mi is not None:
        wanted = min(wanted, cap_mi)
    return wanted if wanted > current_mi else None
