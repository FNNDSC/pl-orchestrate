"""CSV -> jobs.

Generic mapping, no domain knowledge: a column named ``<piping title>.<parameter>``
overrides that parameter of that piping for the row. Columns without a dot are carried
along as the row's identity (they feed the cache key and the results table) but do not
change the pipeline. Blank cells keep the pipeline default.

Three optional mappings let a CSV laid out for the bulk query/retrieve tutorial be used as it is:

* ``search_param`` ("<piping title>.<parameter>"): every ``Search_<tag>`` column is folded into one
  JSON object, ``{"<tag>": value}``, and set as that parameter (pl-dyanon's ``PACSdirective``).
  Blank cells are left out, so they do not filter on that tag.
* ``column_map``: ``{"<column>": "<piping title>.<parameter>"}`` for columns whose header cannot
  carry the target itself, such as ``Dicom path``.
* ``skip_column``: a row with anything in this column (the tutorial's ``status``) is skipped.
"""

from __future__ import annotations

import csv
import hashlib
import json
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from loguru import logger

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


DELIMITERS = (",", "\t", ";")


def delimiter_of(header: str) -> str:
    """The delimiter a header line uses: the one of ``,`` tab ``;`` it has most of.

    A file saved from a spreadsheet is often tab-separated; reading that as commas would
    give one column.
    """
    return max(DELIMITERS, key=header.count) if any(d in header for d in DELIMITERS) else ","


def read_rows(path: Path) -> list[dict[str, str]]:
    return read_table(path)[1]


def read_table(path: Path) -> tuple[list[str], list[dict[str, str]]]:
    """Strict CSV read with errors a user can act on (stray bytes, ragged rows).

    Returns ``(header, rows)``; the header is known even when there are no rows."""
    try:
        with path.open(newline="", encoding="utf-8-sig") as fh:
            delimiter = delimiter_of(fh.readline())
            fh.seek(0)
            reader = csv.DictReader(fh, delimiter=delimiter)
            header = [(name or "").strip() for name in (reader.fieldnames or [])]
            rows = []
            for line_no, row in enumerate(reader, start=2):
                if None in row or any(v is None for v in row.values()):
                    raise PermanentError(
                        f"{path.name} line {line_no}: wrong number of columns "
                        f"(unquoted comma or missing field?)")
                rows.append({(k or "").strip(): v.strip() for k, v in row.items()})
            return header, rows
    except UnicodeDecodeError as ex:
        raise PermanentError(
            f"{path.name} is not valid UTF-8 (byte offset {ex.start}); look for pasted "
            f"characters such as smart quotes or stray symbols and re-save as UTF-8") from ex
    except csv.Error as ex:
        raise PermanentError(f"{path.name}: malformed CSV: {ex}") from ex


def job_key(fingerprint: dict, row: dict[str, str], overrides: dict | None = None) -> str:
    """Identity of a row for the cache: the pipeline and shared settings, the row, and what
    the row resolves to (so changing --searchParam, --columnMap or any later mapping option
    changes the key instead of reporting stale rows as cached)."""
    blob = json.dumps({"fingerprint": fingerprint, "row": row, "overrides": overrides or {}},
                      sort_keys=True)
    return hashlib.sha256(blob.encode()).hexdigest()[:16]


def split_target(target: str, what: str) -> tuple[str, str]:
    """``"<piping title>.<parameter>"`` -> (title, parameter); titles may contain dots."""
    title, dot, param = target.rpartition(".")
    if not dot or not title or not param:
        raise PermanentError(f"{what} {target!r} must look like '<piping title>.<parameter>'")
    return title, param


def check_header(path: Path, header: list[str], search_param: str,
                 column_map: dict[str, str], skip_column: str) -> None:
    """Every column a mapping option names must exist: a typo would otherwise silently do
    nothing (rows not skipped, a value never sent), which is the worst way to find out."""
    def missing(option: str, column: str) -> PermanentError:
        return PermanentError(f"{path.name}: {option} names the column {column!r}, which is not "
                              f"in its header; columns are {header}")
    if skip_column and skip_column not in header:
        raise missing("--skipColumn", skip_column)
    for column in column_map:
        if column not in header:
            raise missing("--columnMap", column)
    if search_param and not any(c.startswith("Search_") and len(c) > 7 for c in header):
        raise PermanentError(f"{path.name}: --searchParam is set but the header has no "
                             f"Search_<tag> column; columns are {header}")


def load_jobs(files: list[Path], static_overrides: dict, fingerprint: dict,
              search_param: str = "", column_map: dict[str, str] | None = None,
              skip_column: str = "") -> list[Job]:
    """One job per row of ``files``; identical rows stay separate jobs."""
    jobs: list[Job] = []
    seen: dict[str, int] = {}
    marked = 0
    blank: list[str] = []
    column_map = column_map or {}
    search_target = split_target(search_param, "--searchParam") if search_param else None
    targets = {column: split_target(t, f"--columnMap[{column!r}]") for column, t in column_map.items()}
    for path in files:
        header, rows = read_table(path)
        check_header(path, header, search_param, column_map, skip_column)
        for line_no, row in enumerate(rows, start=2):
            if not any(row.values()):   # e.g. ',,,' lines a spreadsheet leaves at the end
                blank.append(f"{path.name} line {line_no}")
                continue
            if skip_column and row.get(skip_column, ""):
                marked += 1
                continue
            overrides: dict[str, dict[str, Any]] = {
                title: dict(params) for title, params in static_overrides.items()}
            search: dict[str, str] = {}
            for column, value in row.items():
                if value == "":
                    continue
                if column in targets:
                    title, param = targets[column]
                elif search_target and column.startswith("Search_") and len(column) > 7:
                    search[column[7:]] = value
                    continue
                elif "." in column:
                    title, param = column.rsplit(".", 1)
                else:
                    continue
                overrides.setdefault(title, {})[param] = value
            if search_target:
                if not search:
                    raise PermanentError(
                        f"{path.name} line {line_no}: every Search_ column is blank, which would "
                        f"query without any filter; fill at least one or mark the row in "
                        f"{skip_column or 'a skip column'}")
                overrides.setdefault(search_target[0], {})[search_target[1]] = json.dumps(search)

            base = job_key(fingerprint, row, overrides)
            n = seen.get(base, 0)
            seen[base] = n + 1
            key = base if n == 0 else f"{base}-{n}"  # identical rows stay distinct

            label = ", ".join(f"{k}={v}" for k, v in list(row.items())[:3])
            jobs.append(Job(key=key, index=len(jobs), label=label, overrides=overrides))
    if blank:
        shown = ", ".join(blank[:10]) + (f" and {len(blank) - 10} more" if len(blank) > 10 else "")
        logger.warning(f"skipped {len(blank)} blank row(s): {shown}")
    if marked:
        logger.info(f"skipped {marked} rows marked in the {skip_column!r} column")
    return jobs
