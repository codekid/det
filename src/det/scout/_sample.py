"""What ``_worker`` does for ``scout_sample``: read the saved samples. Asks no website.

What goes back to the server holds shapes (``aaa@aaa.aa``) instead of values, except for fields
the person agreed to show. Fields marked as personal are never shown.

The records come from the raw answers, not from the tables: those give a field one type for all
samples, so they can't show that it was a number at first and text later.
"""

from __future__ import annotations

import json
from collections import Counter
from collections.abc import Collection, Iterator, Mapping, Sequence
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from det.logging import scrub_secrets
from det.runtime.config import resolve_path
from det.runtime.config.pipeline import PipelineConfig
from det.runtime.masking import mask, redact_patterns, shape, suspect
from det.runtime.naming import apply_naming, to_snake_case
from det.scaffold.onboard import records_from_run
from det.scout._look import Path_, _hidden_paths, _safe_name, _type
from det.scout.marks import Marks, to_names
from det.validation.jsonschema_validator import load_json_schema
from det.validation.pii import (
    PERSONAL,
    PII_KEY,
    apply_marks,
    iter_props,
    pii_paths,
    suggest_pii,
)

_MAX_CHARS = 30_000  # of records. An AI app cuts off or refuses a much longer answer.
_MAX_ITEMS = 5  # shown of each list inside a record
_MAX_TEXT = 300
_MAX_DIFFERENCES = 40
_RENAMED = 3  # as many fields gone and new at once may be one change of names
_HIDDEN = "<hidden>"


@dataclass
class _Seen:
    """What one sample holds, by field."""

    days: str
    types: dict[Path_, set[str]] = field(default_factory=dict)
    # Groups that held something. What is missing from any other can't be told.
    filled: set[Path_] = field(default_factory=lambda: {()})


def sample(
    config: PipelineConfig,
    root: Path,
    *,
    samples: Sequence[Mapping[str, Any]],
    show: Collection[str],
    only: Collection[str],
    limit: int,
    marks: Marks,
) -> dict[str, Any]:
    """Records of the *samples* marked ``wanted``, and what differs between those.

    The others only help to tell which fields there are and which are personal.

    *show* names the fields to give real values of, and *only* the fields or groups to give.
    """
    read: list[tuple[Mapping[str, Any], list[dict[str, Any]]]] = []
    hidden: set[Path_] = set()
    for one in samples:
        raw = records_from_run(config, root, Path(one["folder"]))
        named = [apply_naming(record, config.bronze.naming) for record in raw]
        hidden |= _hidden_paths(raw, named)
        read.append((one, named))
    everything = [record for _, records in read for record in records]
    seen = [_look_through(one["days"], records) for one, records in read]
    hidden |= {p for s in seen for p in s.types if any(_safe_name(part) != part for part in p)}
    kinds: dict[Path_, set[str]] = {}
    for one in seen:
        for path, types in one.types.items():
            kinds.setdefault(path, set()).update(types)

    marked, not_found = _marked(config, root, kinds, everything, marks)
    writer = _Writer(marked, hidden, {tuple(name.split(".")) for name in show})
    wanted = [(one["days"], records) for one, records in read if one["wanted"]]
    rows, left_out = _rows(writer, wanted, [tuple(name.split(".")) for name in only], limit)
    compared = [look for (one, _), look in zip(read, seen, strict=True) if one["wanted"]]
    fields = {path: types for path, types in kinds.items() if not _within(path, hidden)}
    return {
        "records": rows,
        "of": sum(len(records) for _, records in wanted),
        "too_long": left_out,
        # For the server, which checks a request for real values against it.
        "fields": {
            ".".join(path): "personal"
            if _mark(path, marked)
            else "group"
            if "group" in types or path in _groups(seen)
            else "value"
            for path, types in fields.items()
        },
        "marks_not_found": to_names(not_found),
        "differences": _differences(compared, hidden) if len(compared) > 1 else None,
    }


def _groups(seen: Sequence[_Seen]) -> set[Path_]:
    return set().union(*(one.filled for one in seen))


def _within(path: Path_, places: Collection[Path_]) -> bool:
    return any(path[:n] in places for n in range(1, len(path) + 1))


def _marked(
    config: PipelineConfig,
    root: Path,
    paths: Collection[Path_],
    records: list[dict[str, Any]],
    marks: Marks,
) -> tuple[dict[Path_, str], list[Path_]]:
    """Personal fields: those marked in the saved schema, and those that look it now, as corrected
    by the person. Also which of their *marks* fit no field.

    Both, and by their tidy names, because ``field_names`` may have changed since the pull. A
    drafted schema leaves out what is inside a field that is a group in one record and text in
    another, so this looks at every path there is.
    """
    every: dict[str, Any] = {}
    for path in paths:
        node = every
        for part in path:
            node = node.setdefault("properties", {}).setdefault(part, {})
    suggest_pii(every, records, free_text=True)
    saved: dict[Path_, str] = {}
    schema = load_json_schema(resolve_path(root, config.schema_path))
    for path, category in pii_paths(schema).items():
        if category != PERSONAL:  # from a mark at the time, which may be gone by now
            saved.setdefault(_tidy(path), category)
    for path, node in iter_props(every):
        if category := saved.get(_tidy(path)):
            node[PII_KEY] = {"category": category}
    not_found = apply_marks(every, marks)
    found: dict[Path_, str] = {}
    for path, category in pii_paths(every).items():
        found.setdefault(_tidy(path), category)
    return found, not_found


def _tidy(path: Path_) -> Path_:
    return tuple(to_snake_case(part) for part in path)


def _mark(path: Path_, marked: Mapping[Path_, str]) -> str | None:
    tidy = _tidy(path)
    return next((marked[tidy[:n]] for n in range(1, len(tidy) + 1) if tidy[:n] in marked), None)


def _kinds(value: Any) -> set[str]:
    """Its type. For a list also what it holds, which can change between samples too."""
    if not isinstance(value, list):
        return {_type(value)}
    kinds: set[str] = set()
    for item in value:
        kinds |= _kinds(item) - {"empty"}
    return {f"list of {kind}" for kind in kinds} or {"empty"}


def _look_through(days: str, records: list[dict[str, Any]]) -> _Seen:
    seen = _Seen(days)

    def look(value: Any, path: Path_) -> None:
        if path:
            seen.types.setdefault(path, set()).update({"empty"} if value == "" else _kinds(value))
        if isinstance(value, dict):
            if value:
                seen.filled.add(path)
            for key, item in value.items():
                look(item, (*path, str(key)))
        elif isinstance(value, list):
            for item in value:
                inside(item, path)

    def inside(item: Any, path: Path_) -> None:
        """A list's items share its path."""
        if isinstance(item, list):
            for inner in item:
                inside(inner, path)
        elif isinstance(item, dict):
            if item:
                seen.filled.add(path)
            for key, inner in item.items():
                look(inner, (*path, str(key)))

    for record in records:
        look(record, ())
    # Not in every record is the same as sometimes empty: both give an empty column.
    counts = Counter(str(name) for record in records for name in record)
    for name, number in counts.items():
        if number < len(records):
            seen.types[(name,)].add("empty")
    return seen


@dataclass(frozen=True)
class _Writer:
    """Turns a record into what the AI may see."""

    marked: Mapping[Path_, str]
    hidden: Collection[Path_]
    show: Collection[Path_]

    def write(self, value: Any, path: Path_, only: Sequence[Path_]) -> Any:
        if path and (category := _mark(path, self.marked)):
            # Whole, whatever the category: ``mask`` shows some values of a few of them.
            return None if value is None else f"[redacted:{category}]"
        if isinstance(value, dict):
            return self._group(value, path, only)
        if isinstance(value, list):
            items = [self.write(item, path, only) for item in value[:_MAX_ITEMS]]
            more = len(value) - len(items)
            return [*items, f"({more} more)"] if more else items
        if value is None or value == "":
            return value
        if path not in self.show:
            return self.shape(value)
        if not isinstance(value, str):
            if scrub_secrets(str(value)) != str(value):  # a key can be a number
                return "[redacted]"
            return mask(value, "suspected")
        # Before it is shortened, so that half an address or key isn't left.
        text = mask(value, "suspected") if suspect(value) else scrub_secrets(redact_patterns(value))
        return text if len(text) <= _MAX_TEXT else f"{text[:_MAX_TEXT]}… ({len(text)} characters)"

    def shape(self, value: Any) -> str:
        return shape(value).removeprefix("[shape:").removesuffix("]")

    def _group(self, group: dict[str, Any], path: Path_, only: Sequence[Path_]) -> dict[str, Any]:
        out: dict[str, Any] = {}
        for key, item in group.items():
            here = (*path, str(key))
            if only and not any(here[: len(o)] == o[: len(here)] for o in only):
                continue
            if here in self.hidden or _safe_name(str(key)) != str(key):
                out[_HIDDEN] = "a name that looks like data"
            else:
                out[str(key)] = self.write(item, here, only)
        return out


def _rows(
    writer: _Writer,
    samples: Sequence[tuple[str, list[dict[str, Any]]]],
    only: Sequence[Path_],
    limit: int,
) -> tuple[list[dict[str, Any]], int]:
    """Up to *limit* records, taken in turn from each sample, and how many were too long."""
    rows: list[dict[str, Any]] = []
    room = _MAX_CHARS
    chosen = list(_in_turn(samples, limit))
    for days, record in chosen:
        row = {"sample": days, "data": writer.write(record, (), only)}
        room -= len(json.dumps(row, ensure_ascii=False, default=str))
        if room < 0:
            break
        rows.append(row)
    rows.sort(key=lambda row: [days for days, _ in samples].index(row["sample"]))
    return rows, len(chosen) - len(rows)


def _in_turn(
    samples: Sequence[tuple[str, list[dict[str, Any]]]], limit: int
) -> Iterator[tuple[str, dict[str, Any]]]:
    longest = max((len(records) for _, records in samples), default=0)
    every = ((d, r[n]) for n in range(longest) for d, r in samples if n < len(r))
    for _, one in zip(range(limit), every, strict=False):
        yield one


def _differences(seen: Sequence[_Seen], hidden: Collection[Path_]) -> dict[str, Any]:
    """What differs between samples, oldest first. ``break_at`` names one that may not fit."""
    found: list[dict[str, Any]] = []
    breaks: dict[str, str] = {}
    paths = dict.fromkeys(path for one in seen for path in one.types)
    for path in paths:
        if _within(path, hidden):
            continue
        name = ".".join(path)
        there = [one for one in seen if path in one.types]
        # Where the group around it was empty or missing too, there is nothing to tell.
        missing = [one for one in seen if path not in one.types and path[:-1] in one.filled]
        if missing:
            days = {"in": [one.days for one in there], "not_in": [one.days for one in missing]}
            found.append({"field": name, "what": "missing from some samples", **days})
        types = {one.days: one.types[path] - {"empty"} for one in there}
        known = [(days, kinds) for days, kinds in types.items() if kinds]
        if any(kinds != known[0][1] for _, kinds in known):
            by_day = {days: " or ".join(sorted(kinds)) for days, kinds in known}
            found.append({"field": name, "what": "another type", "types": by_day})
            before = known[0][1]
            for days, kinds in known[1:]:
                if kinds - before:
                    breaks.setdefault(days, f"{name} has another type")
                before = before | kinds
        empty = [one.days for one in there if "empty" in one.types[path]]
        if empty and len(empty) < len(there):
            found.append({"field": name, "what": "sometimes empty", "in": empty})
    for before, after in zip(seen, seen[1:], strict=False):
        old, new = ({p for p in one.types if len(p) == 1} for one in (before, after))
        if min(len(old - new), len(new - old)) >= _RENAMED:
            breaks.setdefault(after.days, "many fields are gone and many are new")
    order = {"another type": 0, "missing from some samples": 1}
    found.sort(key=lambda one: order.get(one["what"], 2))
    return {
        "found": found[:_MAX_DIFFERENCES],
        "more": max(0, len(found) - _MAX_DIFFERENCES),
        "may_break": [{"from": days, "why": why} for days, why in breaks.items()],
    }
