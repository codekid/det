"""Explain a failed run to an agent without showing it any source data.

The agent needs to know where and why a run failed to fix it. It gets code, SQL, field names,
the types of values, and text DET wrote itself. An error message from a plugin or library can
quote a record, so that text is never passed on.
"""

from __future__ import annotations

import builtins
import dis
import errno
import json
import linecache
import os
import re
import sys
from collections.abc import Collection, Iterator
from pathlib import Path
from types import FunctionType, ModuleType, TracebackType
from typing import Any

import yaml
from jsonschema.exceptions import ValidationError
from pydantic import ValidationError as PydanticValidationError

import det
from det.errors import DetError, error_code, error_details
from det.logging import scrub_secrets
from det.runtime.coerce import CoerceError
from det.runtime.config import PipelineConfig, resolve_path
from det.runtime.masking import hide_paths, mask, mask_policy, sanitize_detail, suspect, touches_pii
from det.runtime.naming import NamingCollisionError
from det.sources.http import HttpError
from det.validation.jsonschema_validator import load_json_schema
from det.validation.pii import PII_KEY, UNREVIEWED, iter_props, pii_paths, unenforced_pii

_DET = Path(det.__file__).resolve().parent
_HIDDEN = "<hidden>"
_NAME = re.compile(r"[A-Za-z_][\w\-]{0,63}")
# DET turns the key "jane@example.com" into "jane_example_com" before a check sees it.
_DATA_NAME = re.compile(r"\d{4}|_(com|org|net|edu|gov|io|co|uk|de|fr)$", re.IGNORECASE)
_MAX_NAMES = 20
_RAISE = {dis.opmap["RAISE_VARARGS"], dis.opmap["RERAISE"]}
# Errors whose built-in text names only types and attributes.
_CODE_ERRORS = (TypeError, AttributeError, NameError)
# DuckDB and dbt errors about the SQL itself. Others can quote the value that failed.
_SQL_ERRORS = (
    "Binder Error",
    "Catalog Error",
    "Parser Error",
    "Syntax Error",
    "IO Error",
    "Permission Error",
    "Not implemented Error",
)


# DET's own messages for these quote the URL, which can hold data.
_HTTP_REASONS = {
    "http_insecure": "refusing to send a credential over plain http; use https",
    "http_other_host": "refusing to send a credential to a website other than base_url's",
    "url_blocked": "the URL needs http(s), a hostname, and an address that isn't private",
}


def explain_error(
    exc: BaseException,
    root: Path,
    *,
    schema: dict[str, Any] | None = None,
    names_reviewed: bool = True,
) -> dict[str, Any]:
    """``error``, ``code`` and ``details`` for *exc*, raised in the project *root*.

    Without *names_reviewed*, a field name that looks like data is hidden even if *schema*
    declares it, because the schema may be drafted from that data.
    """
    try:
        return _explain(exc, root, schema or {}, names_reviewed)
    except Exception:  # noqa: BLE001 - explaining an error must not raise another
        kind = type(exc).__name__
        return {"error": kind, "code": None, "details": {"type": kind}}


def _explain(
    exc: BaseException, root: Path, schema: dict[str, Any], names_reviewed: bool
) -> dict[str, Any]:
    causes = list(_causes(exc))
    code = error_code(exc)
    details: dict[str, Any] = {}
    reason = None
    for cause in causes:
        if found := _schema_problem(cause, schema, names_reviewed):
            reason, details = found
            break
    else:
        reason = _det_text(causes, root) or _library_text(causes[-1], root)
        if _raised_in(causes, code, root):
            details |= clean(error_details(exc))
        reason = reason or _HTTP_REASONS.get(code or "")
        if status := _http_status(causes):
            details["status"] = status
    kind = type(causes[-1]).__name__
    if where := _where(causes, root, fallback="field" not in details):
        details["where"] = where
    if "field" not in details:
        details["type"] = kind
        if not isinstance(causes[-1], DetError) or not reason:
            reason = f"{kind}: {reason}" if reason else kind
    return {
        "error": safe_text(reason or kind),
        "code": code if code is None or _trusted_code(causes, code, root) else None,
        "details": details,
    }


def safe_error(
    exc: BaseException,
    root: Path | None = None,
    *,
    schema: dict[str, Any] | None = None,
    show_code: bool = True,
) -> str:
    """``explain_error`` as one line. *show_code*: end with the line of code that raised it."""
    found = explain_error(exc, root or Path(), schema=schema)
    details, text = found["details"], found["error"]
    if "status" in details:
        text += f" (HTTP {details['status']})"
    facts = [
        f"{key} {', '.join(map(str, v)) if isinstance(v := details[key], list) else v}"
        for key in ("got", "expected", "missing", "undeclared")
        if details.get(key)
    ]
    if facts:
        text += f" ({'; '.join(facts)})"
    if show_code and details.get("where"):
        last = details["where"][-1]
        text += f" at {last['file']}:{last['line']}: {last['code']}"
        if types := last.get("variables"):
            text += f" [{', '.join(f'{k}: {v}' for k, v in types.items())}]"
    return text


def reached_det(exc: BaseException) -> bool:
    """Whether the error came from inside DET, and not from the call into it."""
    tb = exc.__traceback__
    while tb is not None:
        path = _file(tb)
        # server.py only passes the call on.
        if path is not None and path.is_relative_to(_DET) and path != _DET / "mcp/server.py":
            return True
        tb = tb.tb_next
    return False


def full_errors_allowed(config: PipelineConfig, root: Path) -> bool:
    """Whether agents may see a pipeline's error messages as they are.

    A message can quote any field, and nothing in it says which. So the pipeline must be
    ``public`` and tag no field as personal data.
    """
    if config.classification is None or config.classification.tier != "public":
        return False
    try:
        schema = load_json_schema(resolve_path(root, config.schema_path))
        return PII_KEY not in schema and not pii_paths(schema) and not unenforced_pii(schema)
    except Exception:  # noqa: BLE001 - unreadable schema: assume it tags something
        return False


def _causes(exc: BaseException | None) -> Iterator[BaseException]:
    seen: set[int] = set()
    while exc is not None and id(exc) not in seen:  # an error can be its own cause
        seen.add(id(exc))
        yield exc
        exc = exc.__cause__


# --- text that is safe to pass on


def safe_text(value: str) -> str:
    return sanitize_detail(Exception(scrub_secrets(value)))


def clean(value: Any) -> Any:
    if isinstance(value, dict):
        return {safe_name(k): clean(v) for k, v in value.items()}
    if isinstance(value, list | tuple | set):
        return [clean(v) for v in value]
    if value is None or isinstance(value, bool | int | float):
        return value
    return _HIDDEN if suspect(str(value)) else safe_text(str(value))


def safe_name(key: Any, declared: Collection[str] = ()) -> str:
    """A field name. Some APIs use values such as email addresses as keys."""
    text = str(key)
    if text in declared:
        return text
    if not _NAME.fullmatch(text) or _DATA_NAME.search(text) or suspect(text):
        return _HIDDEN
    return text


def _field(path: Any, declared: Collection[str] = ()) -> str:
    names = (str(p) if isinstance(p, int) else safe_name(p, declared) for p in path)
    return ".".join(names) or "the record"


def _type(value: Any) -> str:
    if value is None:
        return "None"
    size = f" ({len(value)})" if isinstance(value, str | bytes | list | tuple | dict | set) else ""
    return type(value).__name__ + size


def _last(tb: TracebackType | None) -> TracebackType | None:
    while tb is not None and tb.tb_next is not None:
        tb = tb.tb_next
    return tb


def _file(tb: TracebackType) -> Path | None:
    name = tb.tb_frame.f_code.co_filename
    return None if name.startswith("<") else Path(name).resolve()


def _is_plugin(path: Path | None, root: Path) -> bool:
    """Code written for one source: in the project, or ``det/sources/<provider>/``."""
    if path is None:
        return False
    if path.is_relative_to(_DET):
        parts = path.relative_to(_DET).parts
        return len(parts) == 3 and parts[0] == "sources" and not parts[2].startswith("_")
    root = root.resolve()
    if not path.is_relative_to(root) or path.is_relative_to(Path(os.__file__).resolve().parent):
        return False
    # A venv may be in the project, and the project may be in Python's prefix (/usr/local).
    prefix = Path(sys.prefix).resolve()
    in_venv = prefix != root and prefix.is_relative_to(root) and path.is_relative_to(prefix)
    return not in_venv and "site-packages" not in path.relative_to(root).parts


def _plugin_packages() -> set[str]:
    """Top-level packages of plugins that aren't in the project: installed or registered."""
    from det.runtime import discovery, registry  # noqa: PLC0415 - they import the runner's modules

    groups = (discovery.SOURCES_GROUP, discovery.MAPPERS_GROUP)
    modules = {ep.module for group in groups for ep in discovery._entry_points(group)}
    factories = [*registry._SOURCE_REGISTRY.values(), *registry._MAPPER_REGISTRY.values()]
    modules |= {str(getattr(f, "__module__", "")) for f in factories}
    return {m.split(".")[0] for m in modules} - {"", "det", "builtins", "functools"}


def _plugin_frames(exc: BaseException, root: Path) -> list[TracebackType]:
    packages = _plugin_packages()
    frames: list[TracebackType] = []
    tb = exc.__traceback__
    while tb is not None:
        package = str(tb.tb_frame.f_globals.get("__name__", "")).split(".")[0]
        if _is_plugin(_file(tb), root) or (package in packages and _file(tb)):
            frames.append(tb)
        tb = tb.tb_next
    return frames


def _raises(tb: TracebackType) -> bool:
    """Whether the line raised the error itself, rather than something it called."""
    return tb.tb_frame.f_code.co_code[tb.tb_lasti] in _RAISE


def _through_plugin(exc: BaseException, root: Path) -> bool:
    """Whether a plugin was running, so that the message may quote what it passed on."""
    return bool(_plugin_frames(exc, root))


def _raised_by_det(exc: BaseException, root: Path) -> bool:
    """Whether DET wrote the message, and not while handling source data."""
    tb = _last(exc.__traceback__)
    path = _file(tb) if tb else None
    if tb is None or path is None or not path.is_relative_to(_DET) or _is_plugin(path, _DET):
        return False
    if isinstance(exc, DetError):
        return True
    data_code = path.relative_to(_DET).parts[0] in ("ingestion", "sources")
    return _raises(tb) and not data_code and not _through_plugin(exc, root)


def _raised_in(causes: list[BaseException], code: str | None, root: Path) -> bool:
    """Whether DET itself raised the error that supplied *code* and its details."""
    coded = next((c for c in causes if getattr(c, "code", None) == code), None)
    return isinstance(coded, DetError) and _raised_by_det(coded, root)


def _trusted_code(causes: list[BaseException], code: str, root: Path) -> bool:
    """False for a code a plugin made up while running, which could hold data."""
    coded = next((c for c in causes if getattr(c, "code", None) == code), None)
    if coded is None or getattr(type(coded), "code", None) == code or _raised_by_det(coded, root):
        return True  # from an HTTP status, the error's class, or DET
    tb = _last(coded.__traceback__)
    source = _source(tb.tb_frame.f_code.co_filename) if tb else []
    return re.search(rf"""["']{re.escape(code)}["']""", "".join(source)) is not None


def _det_text(causes: list[BaseException], root: Path) -> str | None:
    """The first message DET wrote, unless it repeats one that DET didn't."""
    for i, cause in enumerate(causes):
        if not _raised_by_det(cause, root):
            continue
        text = str(cause)
        others = [c for c in causes[i + 1 :] if not _raised_by_det(c, root)]
        if any(str(c) in text for c in others if str(c)):
            continue
        # DET quotes names from the data in some errors.
        return None if any(suspect(w.strip("'\"")) for w in re.split(r"[\s(),;]+", text)) else text
    return None


def _library_text(exc: BaseException, root: Path) -> str | None:
    """The message of an error whose text is known to hold no data."""
    if isinstance(exc, SyntaxError):
        return exc.msg
    if type(exc) is json.JSONDecodeError:
        tb = _last(exc.__traceback__)
        in_json = tb is not None and tb.tb_frame.f_globals.get("__name__") == "json.decoder"
        return f"{exc.msg} (the text is not valid JSON)" if in_json else None
    if isinstance(exc, PydanticValidationError):
        # Without a plugin it is DET's own config, where the full reason helps.
        key = "type" if _through_plugin(exc, root) else "msg"
        return "; ".join(f"{_field(e['loc'])}: {e[key]}" for e in exc.errors())
    if isinstance(exc, ModuleNotFoundError) and str(exc) == f"No module named {exc.name!r}":
        return str(exc)
    if isinstance(exc, yaml.MarkedYAMLError) and not _through_plugin(exc, root):
        mark = exc.problem_mark or exc.context_mark
        at = f" (line {mark.line + 1}, column {mark.column + 1})" if mark else ""
        return f"{exc.problem or exc.context}{at}"
    if type(exc).__module__.lstrip("_").startswith("duckdb"):
        # A plugin may have put data in its SQL. DET passes values separately.
        return None if _through_plugin(exc, root) else sql_error(str(exc))
    if isinstance(exc, OSError) and type(exc).__module__ == "builtins":
        # exc.strerror, and an errno that isn't a known number, can be the plugin's text.
        return os.strerror(exc.errno) if exc.errno in errno.errorcode else None
    tb = _last(exc.__traceback__)
    if type(exc) not in _CODE_ERRORS or tb is None or tb not in _plugin_frames(exc, root):
        return None
    if _raises(tb):
        return None  # the plugin wrote this text
    text = str(exc)
    if text.count("'") % 2:
        return None
    source = "".join(_source(tb.tb_frame.f_code.co_filename))
    known = {type(v).__name__ for v in tb.tb_frame.f_locals.values()} | {"NoneType"}

    def keep(match: re.Match[str]) -> str:
        word = match[1]
        in_code = re.search(rf"(?<!\w){re.escape(word)}(?!\w)", source) if word else None
        return match[0] if in_code or word in known or hasattr(builtins, word) else _HIDDEN

    return re.sub(r"'([^']*)'", keep, text)


# --- where and why


def _got(value: Any, path: Any, schema: dict[str, Any]) -> str:
    """The type of *value*, and its shape (``9,999.99``) unless its field is tagged as PII.

    Always DET's masking for unreviewed data, whatever tier the pipeline claims.
    """
    if value is None or not isinstance(value, str | int | float) or isinstance(value, bool):
        return _type(value)
    policy = mask_policy(schema, None)
    return f"{type(value).__name__} {mask(value, touches_pii(policy, path) or UNREVIEWED)}"


def _schema_problem(
    exc: BaseException, schema: dict[str, Any], names_reviewed: bool
) -> tuple[str, dict[str, Any]] | None:
    declared = {n for path, _ in iter_props(schema) for n in path} if names_reviewed else set()
    if isinstance(exc, CoerceError):
        field = _field(exc.path, declared)
        return f"{field} does not fit the type in the schema", {
            "field": field,
            "got": _got(exc.value, exc.path, schema),
        }
    if isinstance(exc, NamingCollisionError):
        column = safe_name(exc.details.get("column"), declared)
        return f"more than one field becomes the column {column}", {
            "field": column,
            "key": safe_name(exc.details.get("key")),
        }
    if not isinstance(exc, ValidationError):
        return None
    field = _field(exc.absolute_path, declared)
    rule, expected, value = str(exc.validator), exc.validator_value, exc.instance
    got = _got(value, exc.absolute_path, schema)
    details: dict[str, Any] = {"field": field, "rule": rule, "got": got}
    if rule == "additionalProperties" and isinstance(value, dict):
        known = exc.schema.get("properties", {}) if isinstance(exc.schema, dict) else {}
        names = [k for k in value if k not in known]
        details["undeclared_count"] = len(names)
        # This many usually means the source uses data, such as user names, as keys.
        if len(names) <= _MAX_NAMES:
            details["undeclared"] = sorted({safe_name(k) for k in names})
        return f"{field} has fields the schema does not declare", details
    if rule == "required" and isinstance(value, dict) and isinstance(expected, list):
        details["missing"] = [k for k in expected if k not in value]
        return f"{field} is missing required fields", details
    if isinstance(expected, str | int | float | list):
        details["expected"] = expected  # from the schema, not the data
    return f"{field} does not match the schema ({rule})", details


def _http_status(causes: list[BaseException]) -> int | None:
    for cause in causes:
        status = getattr(getattr(cause, "response", None), "status_code", None)
        if status is None and isinstance(cause, HttpError):
            status = cause.details.get("status")
        if isinstance(status, int):
            return status
    return None


def _where(causes: list[BaseException], root: Path, *, fallback: bool) -> list[dict[str, Any]]:
    """The plugin code that led to the error, innermost last. Else, with *fallback*, DET's."""
    exc = causes[-1]
    if isinstance(exc, SyntaxError) and exc.filename:
        path, line = Path(exc.filename).resolve(), exc.lineno or 0
        if _is_plugin(path, root):
            code = _code(path, line, line)
            return [{"file": _relative(path, root), "line": line, "code": code}]
    plugin: list[TracebackType] = []
    ours: list[TracebackType] = []
    for cause in causes:
        found = _plugin_frames(cause, root)
        plugin += found
        tb = cause.__traceback__
        while tb is not None:
            path = _file(tb)
            if tb not in found and path is not None and path.is_relative_to(_DET):
                ours.append(tb)
            tb = tb.tb_next
    seen = {(p["file"], p["line"]): p for p in (_place(tb, root) for tb in plugin)}
    places = list(seen.values())[-3:]
    if places:
        places[-1]["variables"] = {
            name: _type(value)
            for name, value in list(plugin[-1].tb_frame.f_locals.items())[:30]
            if not isinstance(value, ModuleType | FunctionType | type)
            and not name.startswith("_")
            and name != "self"
        }
    elif ours and fallback:
        places = [_place(ours[-1], root)]
    return places


def _place(tb: TracebackType, root: Path) -> dict[str, Any]:
    path, code = _file(tb), tb.tb_frame.f_code
    assert path is not None  # noqa: S101 - callers skip frames without a file
    _, end, _, _ = list(code.co_positions())[tb.tb_lasti // 2]
    return {
        "file": _relative(path, root),
        "line": tb.tb_lineno,
        "function": code.co_name,
        "code": _code(path, tb.tb_lineno, end or tb.tb_lineno),
    }


def _relative(path: Path, root: Path) -> str:
    if "site-packages" in path.parts:
        return "/".join(path.parts[path.parts.index("site-packages") + 1 :])
    base = _DET.parent if path.is_relative_to(_DET) else root.resolve()
    return path.relative_to(base).as_posix() if path.is_relative_to(base) else path.name


def _code(path: Path, first: int, last: int) -> str:
    lines = (line.strip() for line in _source(str(path))[first - 1 : last])
    return scrub_secrets(" ".join(lines))[:200]


def _source(filename: str) -> list[str]:
    linecache.checkcache(filename)  # a server outlives edits to the plugin
    return linecache.getlines(filename)


# --- SQL


def sql_error(text: str, sql: str = "") -> str:
    """A DuckDB or dbt error. Without the value that failed, but with the SQL line, if *sql*
    contains it."""
    kind = re.search(r"^\s*([A-Z][A-Za-z ]* Error): ", text, re.MULTILINE)
    if text.startswith("Compilation Error") or (kind and kind[1] in _SQL_ERRORS):
        return hide_paths(" ".join(scrub_secrets(text).split()))[:600]
    lines = [m for m in re.findall(r"^\s*LINE \d+: (.*)$", text, re.MULTILINE) if m.strip() in sql]
    at = f" at: {hide_paths(scrub_secrets(lines[-1].strip()))[:200]}" if lines else ""
    return (kind[1] if kind else "Runtime Error") + at
