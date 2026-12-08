"""CSV -> jobs.

Generic mapping, no domain knowledge: a column named ``<piping title>.<parameter>``
overrides that parameter of that piping for the row. Columns without a dot are carried
along as the row's identity (they feed the cache key and the results table) but do not
change the pipeline. Blank cells keep the pipeline default.

Domain-specific mappings (e.g. pl-dyanon's ``Search_<tag>`` columns folded into one JSON
``PACSdirective``) belong in an adapter that returns the same ``Job`` objects.
"""

from __future__ import annotations

import csv
import hashlib
import json
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from .cache import WORK_DIR_NAME
from .errors import PermanentError


@dataclass
class Job:
    key: str
    index: int
    label: str
    overrides: dict[str, dict[str, Any]] = field(default_factory=dict)


def find_csvs(inputdir: Path, pattern: str) -> list[Path]:
    return sorted(
        p for p in inputdir.glob(pattern)
        if p.is_file() and WORK_DIR_NAME not in p.relative_to(inputdir).parts
    )


def read_rows(path: Path) -> list[dict[str, str]]:
    """Strict CSV read with errors a user can act on (stray bytes, ragged rows)."""
    try:
        with path.open(newline="", encoding="utf-8-sig") as fh:
            reader = csv.DictReader(fh)
            rows = []
            for line_no, row in enumerate(reader, start=2):
                if None in row or any(v is None for v in row.values()):
                    raise PermanentError(
                        f"{path.name} line {line_no}: wrong number of columns "
                        f"(unquoted comma or missing field?)")
                rows.append({(k or "").strip(): v.strip() for k, v in row.items()})
            return rows
    except UnicodeDecodeError as ex:
        raise PermanentError(
            f"{path.name} is not valid UTF-8 (byte offset {ex.start}); look for pasted "
            f"characters such as smart quotes or stray symbols and re-save as UTF-8") from ex
    except csv.Error as ex:
        raise PermanentError(f"{path.name}: malformed CSV: {ex}") from ex


def job_key(fingerprint: dict, row: dict[str, str]) -> str:
    blob = json.dumps({"fingerprint": fingerprint, "row": row}, sort_keys=True)
    return hashlib.sha256(blob.encode()).hexdigest()[:16]


def load_jobs(files: list[Path], static_overrides: dict, fingerprint: dict) -> list[Job]:
    jobs: list[Job] = []
    seen: dict[str, int] = {}
    for path in files:
        for row in read_rows(path):
            base = job_key(fingerprint, row)
            n = seen.get(base, 0)
            seen[base] = n + 1
            key = base if n == 0 else f"{base}-{n}"  # identical rows stay distinct

            overrides: dict[str, dict[str, Any]] = {
                title: dict(params) for title, params in static_overrides.items()}
            for column, value in row.items():
                if "." not in column or value == "":
                    continue
                title, param = column.rsplit(".", 1)
                overrides.setdefault(title, {})[param] = value

            label = ", ".join(f"{k}={v}" for k, v in list(row.items())[:3])
            jobs.append(Job(key=key, index=len(jobs), label=label, overrides=overrides))
    return jobs
