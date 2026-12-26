"""Explain a failed run to the AI without showing it any source data.

The AI needs to know where and why a run failed to fix it. It gets code, SQL, field names,
the types of values, and text DET wrote itself. An error message from a plugin or library can
quote a record, so that text is never passed on.
"""

from __future__ import annotations

import builtins
import dis
import json
import linecache
import re
from collections.abc import Iterator
from pathlib import Path
from types import FunctionType, ModuleType, TracebackType
from typing import Any

from jsonschema.exceptions import ValidationError
from pydantic import ValidationError as PydanticValidationError

import det
from det.errors import DetError, error_code, error_details
from det.logging import scrub_secrets
from det.mcp.errors import sanitize_detail
from det.mcp.pii import mask, mask_policy, suspect, touches_pii
from det.runtime.coerce import CoerceError
from det.runtime.naming import NamingCollisionError
from det.scaffold.onboard import OnboardStepError
from det.sources.http import HttpError
from det.validation.pii import UNREVIEWED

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
_SQL_ERRORS = ("Binder Error", "Catalog Error", "Parser Error", "Syntax Error")


def explain(
    exc: Exception, root: Path, *, schema: dict[str, Any] | None = None, dbt_log_start: int = 0
) -> dict[str, Any]:
    """``error``, ``code`` and ``details`` for *exc*, raised by a run in the project *root*."""
    causes = list(_causes(exc))
    details: dict[str, Any] = {}
    if isinstance(exc, OnboardStepError):
        details["step"] = exc.step
    code = error_code(exc)
    reason = None
    for cause in causes:
        if found := _schema_problem(cause, schema or {}):
            reason, extra = found
            details |= extra
            break
    else:
        reason = _det_text(causes) or _library_text(causes[-1], root)
        if _raised_in(causes, code):
            details |= clean(error_details(exc))
        if status := _http_status(causes):
            details["status"] = status
    if code == "dbt_failed":
        reason = "dbt could not build the models"
        details["dbt"] = _dbt_failures(root, dbt_log_start)
    elif where := _where(causes, root):
        details["where"] = where
    kind = type(causes[-1]).__name__
    if "field" not in details and not isinstance(causes[-1], OnboardStepError):
        details["type"] = kind
        reason = f"{kind}: {reason}" if reason else kind
    return {
        "error": _text(reason or kind),
        "code": code if code is None or _trusted_code(causes, code) else None,
        "details": details,
    }


def _causes(exc: BaseException | None) -> Iterator[BaseException]:
    seen: set[int] = set()
    while exc is not None and id(exc) not in seen:  # an error can be its own cause
        seen.add(id(exc))
        yield exc
        exc = exc.__cause__


# --- text that is safe to pass on


def _text(value: str) -> str:
    return sanitize_detail(Exception(scrub_secrets(value)))


def clean(value: Any) -> Any:
    if isinstance(value, dict):
        return {_name(k): clean(v) for k, v in value.items()}
    if isinstance(value, list | tuple | set):
        return [clean(v) for v in value]
    if value is None or isinstance(value, bool | int | float):
        return value
    return _HIDDEN if suspect(str(value)) else _text(str(value))


def _name(key: Any) -> str:
    """A field name. Some APIs use values such as email addresses as keys."""
    text = str(key)
    if not _NAME.fullmatch(text) or _DATA_NAME.search(text) or suspect(text):
        return _HIDDEN
    return text


def _field(path: Any) -> str:
    return ".".join(str(p) if isinstance(p, int) else _name(p) for p in path) or "the record"


def _type(value: Any) -> str:
    if value is None:
        return "None"
    size = f" ({len(value)})" if isinstance(value, str | bytes | list | tuple | dict | set) else ""
    return type(value).__name__ + size


def _last(tb: TracebackType | None) -> TracebackType | None:
    while tb is not None and tb.tb_next is not None:
        tb = tb.tb_next
    return tb


def _raised_by_det(exc: BaseException) -> bool:
    tb = _last(exc.__traceback__)
    return tb is not None and Path(tb.tb_frame.f_code.co_filename).resolve().is_relative_to(_DET)


def _raised_in(causes: list[BaseException], code: str | None) -> bool:
    """Whether DET itself raised the error that supplied *code* and its details."""
    coded = next((c for c in causes if getattr(c, "code", None) == code), None)
    return isinstance(coded, DetError) and _raised_by_det(coded)


def _trusted_code(causes: list[BaseException], code: str) -> bool:
    """False for a code a plugin made up while running, which could hold data."""
    coded = next((c for c in causes if getattr(c, "code", None) == code), None)
    if coded is None or getattr(type(coded), "code", None) == code or _raised_by_det(coded):
        return True  # from an HTTP status, the error's class, or DET
    tb = _last(coded.__traceback__)
    source = linecache.getlines(tb.tb_frame.f_code.co_filename) if tb else []
    return re.search(rf"""["']{re.escape(code)}["']""", "".join(source)) is not None


def _det_text(causes: list[BaseException]) -> str | None:
    """The first message DET wrote, unless it repeats one that DET didn't."""
    for i, cause in enumerate(causes):
        if not isinstance(cause, DetError) or not _raised_by_det(cause):
            continue
        text = str(cause)
        others = [c for c in causes[i + 1 :] if not (isinstance(c, DetError) and _raised_by_det(c))]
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
        return "; ".join(f"{_field(e['loc'])}: {e['type']}" for e in exc.errors())
    tb = _last(exc.__traceback__)
    if type(exc) not in _CODE_ERRORS or tb is None or not _in_project(tb, root):
        return None
    if tb.tb_frame.f_code.co_code[tb.tb_lasti] in _RAISE:
        return None  # the plugin wrote this text
    text = str(exc)
    if text.count("'") % 2:
        return None
    source = "".join(linecache.getlines(tb.tb_frame.f_code.co_filename))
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
    exc: BaseException, schema: dict[str, Any]
) -> tuple[str, dict[str, Any]] | None:
    if isinstance(exc, CoerceError):
        field = _field(exc.path)
        return f"{field} does not fit the type in the schema", {
            "field": field,
            "got": _got(exc.value, exc.path, schema),
        }
    if isinstance(exc, NamingCollisionError):
        column = _name(exc.details.get("column"))
        return f"more than one field becomes the column {column}", {
            "field": column,
            "key": _name(exc.details.get("key")),
        }
    if not isinstance(exc, ValidationError):
        return None
    field = _field(exc.absolute_path)
    rule, expected, value = str(exc.validator), exc.validator_value, exc.instance
    got = _got(value, exc.absolute_path, schema)
    details: dict[str, Any] = {"field": field, "rule": rule, "got": got}
    if rule == "additionalProperties" and isinstance(value, dict):
        declared = exc.schema.get("properties", {}) if isinstance(exc.schema, dict) else {}
        names = [k for k in value if k not in declared]
        details["undeclared_count"] = len(names)
        # This many usually means the source uses data, such as user names, as keys.
        if len(names) <= _MAX_NAMES:
            details["undeclared"] = sorted({_name(k) for k in names})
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


def _in_project(tb: TracebackType, root: Path) -> bool:
    return Path(tb.tb_frame.f_code.co_filename).resolve().is_relative_to(root.resolve())


def _where(causes: list[BaseException], root: Path) -> list[dict[str, Any]]:
    """The project's own code that led to the error, innermost last."""
    exc = causes[-1]
    if isinstance(exc, SyntaxError) and exc.filename:
        path = Path(exc.filename).resolve()
        if path.is_relative_to(root.resolve()):
            line = exc.lineno or 0
            return [{"file": _relative(path, root), "line": line, "code": _code(path, line)}]
    frames: list[TracebackType] = []
    for cause in causes:
        tb = cause.__traceback__
        while tb is not None:
            if _in_project(tb, root):
                frames.append(tb)
            tb = tb.tb_next
    seen: dict[tuple[str, int], dict[str, Any]] = {}
    for tb in frames:
        path = Path(tb.tb_frame.f_code.co_filename).resolve()
        seen[(str(path), tb.tb_lineno)] = {
            "file": _relative(path, root),
            "line": tb.tb_lineno,
            "function": tb.tb_frame.f_code.co_name,
            "code": _code(path, tb.tb_lineno),
        }
    places = list(seen.values())[-3:]
    if places:
        places[-1]["variables"] = {
            name: _type(value)
            for name, value in list(frames[-1].tb_frame.f_locals.items())[:30]
            if not isinstance(value, ModuleType | FunctionType | type) and not name.startswith("_")
        }
    return places


def _relative(path: Path, root: Path) -> str:
    return path.relative_to(root.resolve()).as_posix()


def _code(path: Path, line: int) -> str:
    return scrub_secrets(linecache.getline(str(path), line).strip())[:200]


def dbt_log_size(root: Path) -> int:
    log = root / "dbt/logs/dbt.log"
    return log.stat().st_size if log.exists() else 0


def _dbt_failures(root: Path, log_start: int) -> list[dict[str, str]]:
    """What failed in the latest dbt build."""
    results = root / "dbt/target/run_results.json"
    if results.exists():
        return [
            {
                "name": str(item["unique_id"]).split(".")[2],
                "status": item["status"],
                "error": _dbt_error(item),
            }
            for item in json.loads(results.read_text(encoding="utf-8"))["results"]
            if item["status"] in ("error", "fail")
        ][:10]
    # It stopped before running any SQL, so its log can't quote data.
    log = root / "dbt/logs/dbt.log"
    if not log.exists():
        return []
    with log.open("rb") as fh:
        fh.seek(log_start)
        text = fh.read().decode(errors="replace")
    _, found, error = text.partition("Encountered an error:")
    lines = re.sub(r"\x1b\[[0-9;]*m", "", error).strip().splitlines()[:8]
    return (
        [{"name": "dbt project", "status": "error", "error": _text("\n".join(lines))}]
        if found
        else []
    )


def _dbt_error(item: dict[str, Any]) -> str:
    text = item["message"] or ""
    if item["status"] == "fail" or text.startswith("Compilation Error"):
        return _text_with_sql(text)
    kind = re.search(r"^\s*([A-Z][A-Za-z ]* Error): ", text, re.MULTILINE)
    if kind and kind[1] in _SQL_ERRORS:
        return _text_with_sql(text)
    sql = item.get("compiled_code") or ""
    lines = [m for m in re.findall(r"^\s*LINE \d+: (.*)$", text, re.MULTILINE) if m.strip() in sql]
    at = f" at: {scrub_secrets(lines[-1].strip())[:200]}" if lines else ""
    return (kind[1] if kind else "Runtime Error") + at


def _text_with_sql(text: str) -> str:
    """Like ``_text``, which would drop the SQL line."""
    return " ".join(scrub_secrets(text).split())[:600]
