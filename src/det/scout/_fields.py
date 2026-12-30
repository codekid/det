"""What ``_worker`` does for the report: describe the fields in the saved samples.

Read from the raw answers, because the drafted schema holds tidied names, and the data team needs
those the API sends. No value goes back to the server, only shapes (``_pages``).
"""

from __future__ import annotations

import re
from collections import Counter
from collections.abc import Iterator, Mapping, Sequence
from pathlib import Path
from typing import Any

from det.logging import get_logger
from det.runtime.config.pipeline import PipelineConfig
from det.runtime.naming import to_snake_case
from det.scaffold.onboard import pages_from_run
from det.scout._look import Path_, _safe_name
from det.scout._pages import pages
from det.scout._sample import _mark, _marked, _tidy
from det.scout.marks import Marks, said
from det.scout.report.spec import SpecField
from det.scout.report.transform import works_on

logger = get_logger(__name__)

_ITEM = "[]"  # a step into a list. No field that is kept can have this name
_COLUMN = re.compile(r"[a-z_][a-z0-9_]*")


def describe(
    config: PipelineConfig, root: Path, *, samples: Sequence[Mapping[str, Any]], marks: Marks
) -> dict[str, Any]:
    """The fields of every record in *samples*, oldest first, and which of them may be personal.

    Also what the pages of the newest one look like.
    """
    by_page = [pages_from_run(config, root, Path(one["folder"])) for one in samples]
    pulls = [[record for page in pull for record in page] for pull in by_page]
    records = [record for pull in pulls for record in pull]
    types: dict[Path_, set[str]] = {}
    places: Counter[Path_] = Counter()  # records, groups or items at a path, also empty ones
    filled: Counter[Path_] = Counter()
    left_out: set[Path_] = set()

    def look(value: Any, path: Path_) -> None:
        places[path] += 1
        kinds = types.setdefault(path, set())
        if value is None or value == "":
            return
        filled[path] += 1
        kinds.add(_json_type(value))
        for name, inner in _inside(value):
            if name != _ITEM and _safe_name(name) != name:
                left_out.add((*path, name))
            else:
                look(inner, (*path, name))

    for record in records:
        look(record, ())

    def always(path: Path_) -> bool:
        if not path:
            return True
        # An item is only expected where the list has one, and a field in every group or item.
        expected = places[path] if path[-1] == _ITEM else places[path[:-1]]
        return filled[path] == expected and always(path[:-1])

    groups = {path[:-1] for path in types if path}
    shown = [path for path in types if path and not (types[path] == {"object"} and path in groups)]
    columns = {path: _column(path) for path in shown}
    taken = Counter(columns.values())
    names = {_names(path) for path in types if _names(path)}
    marked, _ = _marked(config, root, names, records, marks)

    def confirmed(path: Path_) -> bool:
        return said(marks, _tidy(_names(path))) is True

    masks: dict[Path_, str] = {}
    for path in types:
        # The outermost marked one covers what is inside it.
        around = [path[:n] for n in range(1, len(path) + 1)]
        hidden = [(whole, kind) for whole in around if (kind := _mark(_names(whole), marked))]
        # One that the person named is listed too, in a group that is only a guess.
        named = [(whole, kind) for whole, kind in hidden if confirmed(whole)]
        masks.update([*hidden[:1], *named[:1]])
    fields = [
        {
            "path": _join(path),
            "column": columns[path] if taken[columns[path]] == 1 else None,
            "types": sorted(types[path] - ({"integer"} if "number" in types[path] else set())),
            "always_present": always(path),
            "unique": always(path) and _unique(path, types[path], pulls),
        }
        for path in shown
    ]
    return {
        "sample": {"records": len(records), "names_left_out": len(left_out)},
        "fields": fields,
        "pages": pages(
            by_page[-1] if samples[-1]["by_page"] else pulls[-1:] if pulls[-1] else [],
            marked,
            ended=samples[-1]["complete"],
        ),
        "sql_works": _sql_works(config.canonical_id, fields, pulls),
        "masking": [
            {
                "path": _join(path),
                "category": category,
                "confirmed": confirmed(path),
            }
            for path, category in masks.items()
        ],
    }


def _unique(path: Path_, kinds: set[str], pulls: Sequence[Sequence[dict[str, Any]]]) -> bool:
    """Whether the values at *path*, which every record has, differ within each pull."""
    if _ITEM in path or not kinds <= {"string", "integer"} or max(map(len, pulls)) < 2:
        return False
    for pull in pulls:
        values: list[Any] = list(pull)
        for name in path:
            values = [value[name] for value in values]
        if len(set(map(str, values))) < len(values):
            return False
    return True


def _sql_works(
    source: str, fields: Sequence[dict[str, Any]], pulls: Sequence[Sequence[dict[str, Any]]]
) -> bool:
    try:
        return works_on(source, [SpecField(**one) for one in fields], pulls)
    except Exception as exc:  # noqa: BLE001 - the report is still useful without the SQL
        # Only its kind: the message can quote a value.
        logger.warning("the SQL doesn't work on the sample", error=type(exc).__name__)
        return False


def _inside(value: Any) -> Iterator[tuple[str, Any]]:
    if isinstance(value, dict):
        yield from ((str(name), inner) for name, inner in value.items())
    elif isinstance(value, list):
        yield from ((_ITEM, item) for item in value)


def _names(path: Path_) -> Path_:
    """Marks don't know lists: their items share the list's path."""
    return tuple(part for part in path if part != _ITEM)


def _join(path: Path_) -> str:
    return ".".join(path).replace(f".{_ITEM}", _ITEM)


def _column(path: Path_) -> str | None:
    name = "__".join(to_snake_case(part) for part in path if part != _ITEM)
    return name if _ITEM not in path and _COLUMN.fullmatch(name) else None


def _json_type(value: Any) -> str:
    if isinstance(value, bool):
        return "boolean"
    if isinstance(value, int):
        return "integer"
    if isinstance(value, float):
        return "number"
    if isinstance(value, dict):
        return "object"
    return "array" if isinstance(value, list) else "string"
