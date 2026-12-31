"""What ``_worker`` does for ``scout_inspect`` and ``scout_preview``. Saves nothing.

What goes back to the server, and from there to the AI, holds field names, types and shapes
(``aaa@aaa.aa``), never values. A name that looks like data is hidden too.
"""

from __future__ import annotations

import copy
import json
import re
from collections import Counter
from collections.abc import Iterable, Mapping, Set
from pathlib import Path
from typing import Any

from det.logging import holds_secret, scrub_secrets
from det.mcp.api_probe import get_once, probe_url
from det.mcp.rest_suggest import suggest_rest_config
from det.runtime.config import resolve_path
from det.runtime.config.pipeline import PipelineConfig
from det.runtime.explain import safe_name
from det.runtime.masking import shape
from det.runtime.naming import apply_naming
from det.scaffold.flatten import plan_flatten
from det.scaffold.onboard import dbt_plan, draft_schema, preview_records, schema_is_placeholder
from det.scout.marks import Marks, to_names
from det.sources.base import Interval
from det.sources.http_json import dig, source_bearer_token
from det.sources.rest import rest_request
from det.validation.jsonschema_validator import load_json_schema
from det.validation.pii import apply_marks

# A page of records with long texts easily passes det-mcp's limit, which is on what it shows.
_MAX_BYTES = 8 * 1024 * 1024
_MAX_ITEMS = 200  # looked at in each list inside a record
_MAX_FIELDS = 150
_MAX_AROUND = 40
_HIDDEN = "<hidden>"
HIDDEN_KEY = "[hidden]"
_WORD = re.compile(r"[A-Z]?[a-z]+|[A-Z]+(?![a-z])")
# Where APIs put their records, for a list that is empty.
_LIST_NAMES = {"data", "docs", "entries", "features", "hits", "items", "objects", "records"} | {
    "results",
    "rows",
    "value",
}
# What a top-level field needs to become a column: DET writes it in SQL without quotes.
_COLUMN = re.compile(r"(?!__)[^\W\d]\w*")

Path_ = tuple[str, ...]


def inspect(config: PipelineConfig, interval: Interval) -> dict[str, Any]:
    """Ask the API once and describe the answer."""
    options = config.source.overrides
    base_url, path, params, headers = rest_request(options, interval)
    status, got, raw = get_once(
        probe_url(base_url, path),
        params=params,
        headers={"User-Agent": _user_agent(), **headers},
        token=source_bearer_token(options, source_name=config.source.type),
        max_bytes=_MAX_BYTES,
    )
    found: dict[str, Any] = {"status": status}
    if 300 <= status < 400:
        return found | {"answer": "redirect"}
    if not raw.strip():
        return found | {"answer": "empty"}
    if len(raw) > _MAX_BYTES:
        return found | {"answer": "too_big"}
    try:
        body = json.loads(raw)
    except ValueError:
        html = "html" in got.get("content-type", "").lower()
        return found | {"answer": "web_page" if html else "not_json"}
    found["answer"] = "json"
    if not 200 <= status < 300:
        return found | {"around": _describe([body], _MAX_AROUND)[0]}
    return found | _records(body, got, params, options.get("record_path") or None)


def shape_of(value: Any) -> str:
    """How *value* is written. Not for one with a saved key in it: that tells how the key looks."""
    if holds_secret(str(value)):
        return HIDDEN_KEY
    return shape(value).removeprefix("[shape:").removesuffix("]")


def _user_agent() -> str:
    """What a pull calls itself. Some websites refuse other names."""
    from dlt.sources.helpers.requests.retry import Client  # noqa: PLC0415

    return str(Client(raise_for_status=False).session.headers["User-Agent"])


def _records(
    body: Any, headers: Mapping[str, str], params: Mapping[str, Any], saved: str | None
) -> dict[str, Any]:
    suggested = suggest_rest_config(body, headers, params=params)
    place, paging = suggested["record_path"], suggested["paginator"]
    if saved and isinstance(dig(body, saved), list):
        place = saved  # someone chose it, and it works
    elif place is None and isinstance(body, dict):
        place = _empty_list(body)
    records = dig(body, place) if place else body
    is_list = isinstance(records, list)
    if is_list and not all(isinstance(record, dict) for record in records):
        return {"answer": "mixed"}  # a pull would drop what isn't a record
    fields, more, *_ = _describe(records if is_list else [records], _MAX_FIELDS)
    found: dict[str, Any] = {
        "records": len(records) if is_list else None,
        "fields": fields,
        "more_fields": more,
        "paging": paging,
        "total_at": _total(body, len(records), place) if is_list else None,
    }
    if found["total_at"]:
        total = dig(body, found["total_at"])
        if scrub_secrets(str(total)) == str(total):  # a key can be a number
            found["total"] = total
    # The place is made of names from the answer, which can hold data like any other.
    if isinstance(paging, dict) and not _safe_place(
        paging.get("next_url_path") or paging.get("cursor_path")
    ):
        found |= {"paging": "single_page", "paging_hidden": True}
    if _safe_place(place):
        found["records_at"] = place
    else:
        found["records_at_hidden"] = True
    if isinstance(body, dict) and place:
        found["around"] = _describe([body], _MAX_AROUND, skip=tuple(place.split(".")))[0]
    return found


def _safe_name(name: str) -> str:
    # Scrubbed first: an API may use the key it was sent as a name.
    return safe_name(scrub_secrets(name))


def _safe_place(place: str | None) -> bool:
    return place is None or all(_safe_name(part) == part for part in place.split("."))


def _empty_list(node: Any, at: str = "", depth: int = 3) -> str | None:
    """Where an empty list is that probably holds the records when there are any."""
    if not isinstance(node, dict) or not depth:
        return None
    for key, value in node.items():
        if "." in key:  # a dotted path can't lead there
            continue
        here = f"{at}.{key}" if at else str(key)
        if value == [] and key.lower() in _LIST_NAMES:
            return here
        if found := _empty_list(value, here, depth - 1):
            return found
    return None


def _total(node: Any, count: int, skip: str | None, at: str = "") -> str | None:
    """Where the answer gives a total higher than *count*, outside the records."""
    if not isinstance(node, dict) or at == skip:
        return None
    for key, value in node.items():
        here = f"{at}.{key}" if at else str(key)
        if _safe_name(key) != key:
            continue
        if type(value) is int and value > count and _names_a_total(key):
            return here
        if found := _total(value, count, skip, here):
            return found
    return None


def _names_a_total(key: str) -> bool:
    words = [word.lower() for word in _WORD.findall(key)]
    if any(word.startswith("page") for word in words):  # suggest_rest_config knows this one
        return False
    return any(w.startswith("total") or w in ("count", "found", "hits", "matches") for w in words)


def preview(config: PipelineConfig, root: Path, interval: Interval, marks: Marks) -> dict[str, Any]:
    """Fetch the first page as a pull would, and say what a pull would build from it."""
    records = preview_records(config, root, interval)
    if not records:
        return {"records": 0}
    if problem := _names_problem(config, records):
        return {"records": len(records)} | problem
    draft = draft_schema(config, records, pii="suggested", marks=marks, free_text=True)
    kept = not schema_is_placeholder(config, root)
    schema = load_json_schema(resolve_path(root, config.schema_path)) if kept else draft.schema
    tags = {tuple(tag["path"].split(".")): tag["category"] for tag in draft.pii}
    named = [apply_naming(record, config.bronze.naming) for record in records]
    fields, more, personal, inside = _describe(
        named, _MAX_FIELDS, tags=tags, hide=_hidden_paths(records, named)
    )
    return {
        "records": len(records),
        "fields": fields,
        "more_fields": more,
        "personal": personal,
        "inside_personal": inside,
        "marks_not_found": to_names(apply_marks(copy.deepcopy(draft.schema), marks)),
        "fields_already_saved": kept,
        "tables": [Path(m["path"]).stem for m in dbt_plan(config, schema, root)["models"]],
    }


def _names_problem(config: PipelineConfig, records: list[dict[str, Any]]) -> dict[str, Any] | None:
    """Why the fields' names would make a pull fail, and whether ``field_names`` helps."""
    if (bad := _bad_names(config, records)) is None:
        return None
    naming = config.bronze.naming.model_copy(update={"style": "identity"})
    flatten = config.dbt.stg.flatten.model_copy(update={"depth": 0})
    stg = config.dbt.stg.model_copy(update={"flatten": flatten})
    original = config.model_copy(
        update={
            "bronze": config.bronze.model_copy(update={"naming": naming}),
            "dbt": config.dbt.model_copy(update={"stg": stg}),
        }
    )
    left = _bad_names(original, records)
    hide: set[Path_] = set()
    if bad and not left:
        named = [apply_naming(record, config.bronze.naming) for record in records]
        hide = _hidden_paths(records, named)
    # Those that stay bad are the ones to tell about.
    names = [_HIDDEN if (name,) in hide else _safe_name(name) for name in left or bad]
    return {"bad_names": names, "original_helps": left is None}


def _hidden_paths(raw: Iterable[Any], named: Iterable[Any], at: Path_ = ()) -> set[Path_]:
    """Where *named* has a name that looked like data before ``apply_naming`` tidied it.

    ``jane@example.xyz`` becomes ``jane_example_xyz``, which looks like any other name.
    """
    found: set[Path_] = set()
    for old, new in zip(raw, named, strict=True):
        if isinstance(old, list):
            found |= _hidden_paths(old, new, at)
        if not isinstance(old, dict):
            continue
        kept = [(str(key), value) for key, value in old.items() if key is not None]
        for (key, value), (name, tidied) in zip(kept, new.items(), strict=True):
            path = (*at, name)
            if _safe_name(key) != key:
                found.add(path)
            elif isinstance(value, dict):
                found |= _hidden_paths([value], [tidied], path)
            elif isinstance(value, list):
                found |= _hidden_paths(value, tidied, path)
    return found


def _bad_names(config: PipelineConfig, records: list[dict[str, Any]]) -> list[str] | None:
    """Names that can't become columns. None if all can; empty if they are inside a group."""
    try:
        named = [apply_naming(record, config.bronze.naming) for record in records]
        plan_flatten(draft_schema(config, records, pii="none").schema, config.dbt.stg.flatten)
    except ValueError:  # two become the same, or one inside a group can't be part of a column
        return []
    names = dict.fromkeys(str(name) for record in named for name in record)
    taken = Counter(name.lower() for name in names)
    reserved = _reserved_words()
    bad = [
        name
        for name in names
        if not _COLUMN.fullmatch(name) or name.lower() in reserved or taken[name.lower()] > 1
    ]
    return bad or None


def _reserved_words() -> set[str]:
    import duckdb  # noqa: PLC0415

    with duckdb.connect() as db:
        rows = db.execute(
            "select keyword_name from duckdb_keywords() where keyword_category = 'reserved'"
        ).fetchall()
    return {word for (word,) in rows}


def _describe(
    records: Iterable[Any],
    limit: int,
    *,
    skip: Path_ | None = None,
    tags: Mapping[Path_, str] | None = None,
    hide: Set[Path_] = frozenset(),
) -> tuple[list[dict[str, str]], int, int, int]:
    """Each field's name, type and shape, how many didn't fit, and how many may be personal.

    A personal group counts as one field, as in the saved schema. Last is how many of the fields
    are inside one. Personal ones come first if not all fit.
    """
    types: dict[Path_, list[str]] = {}
    shapes: dict[Path_, str] = {}

    def look(value: Any, path: Path_) -> None:
        if path and path == skip:
            return
        if path:
            seen, kind = types.setdefault(path, []), _type(value)
            if kind not in seen:
                seen.append(kind)
            if (
                path not in shapes
                and value not in (None, "")
                and not isinstance(value, dict | list)
            ):
                shapes[path] = shape_of(value)
        if isinstance(value, dict):
            for key, item in value.items():
                look(item, (*path, str(key)))
        elif isinstance(value, list):
            for item in value[:_MAX_ITEMS]:
                if isinstance(item, dict):
                    look(item, path)
                elif path and path not in shapes and isinstance(item, str | int | float):
                    shapes[path] = shape_of(item)

    for record in records:
        look(record, ())
    out: list[dict[str, str]] = []
    hidden, personal, inside = False, set[Path_](), 0
    for path, kinds in types.items():
        at = next((p for p in tags or {} if path[: len(p)] == p), None)
        looks = tags[at] if tags and at else None
        if at:
            personal.add(at)
        name = ".".join(_safe_name(part) for part in path)
        if _HIDDEN in name or any(path[:n] in hide for n in range(1, len(path) + 1)):
            hidden = True
            continue
        field = {"name": name, "type": " or ".join(k for k in kinds if k != "empty") or "empty"}
        inside += at is not None and at != path
        if looks:
            field["personal"] = looks
        elif path in shapes and shapes[path] != "bool":
            field["looks_like"] = shapes[path]
        out.append(field)
    if hidden:
        out.append({"name": _HIDDEN, "type": "names that look like data"})
    if len(out) > limit:
        out.sort(key=lambda field: "personal" not in field)
    return out[:limit], max(0, len(out) - limit), len(personal), inside


def _type(value: Any) -> str:
    if value is None:
        return "empty"
    if isinstance(value, bool):
        return "yes or no"
    if isinstance(value, int | float):
        return "number"
    if isinstance(value, dict):
        return "group"
    return "list" if isinstance(value, list) else "text"
