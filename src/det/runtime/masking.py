"""What agents may see of a value or an error message.

Here and not in ``det.mcp``, because the runtime must not need the ``mcp`` extra.
"""

from __future__ import annotations

import json
import re
from collections.abc import Iterable
from typing import Any

from det.runtime.config import ClassificationConfig
from det.validation.pii import (
    RESTRICTED,
    SHAPE_ONLY,
    SUSPECTED,
    UNREVIEWED,
    FieldPath,
    pii_paths,
    value_pattern,
)

# Columns DET adds to every bronze row.
META_COLUMNS = frozenset(
    {
        "__row_hash",
        "__filename",
        "__extract_run_datetime",
        "__bronze_loaded_at",
        "__interval_start_datetime",
        "__interval_end_datetime",
    }
)
# Table-wide categories that still look at each value (vs a field tag: mask outright).
_SOFT = SHAPE_ONLY | {SUSPECTED}
_SHAPE_MAX = 32

# Match absolute POSIX paths with at least two components, e.g.
# /Users/alice/dev/project/data/file.db or /home/runner/work/...
_ABS_PATH = re.compile(r"(?<!\w)((?:/[A-Za-z0-9_.~@-]+){2,}/?)")

# DuckDB error messages often include the full user SQL after "in SQL: ...".
# Truncate the message before that fragment reaches the agent.
_SQL_TRAILER = re.compile(r"\s+(?:in SQL|LINE \d+).*", re.DOTALL | re.IGNORECASE)

_MAX_DETAIL_LEN = 400


def hide_paths(text: str) -> str:
    return _ABS_PATH.sub("<path>", text)


def sanitize_detail(exc: Exception) -> str:
    """Return a sanitized one-line summary of *exc* safe to include in an MCP response.

    - Absolute filesystem paths are replaced with ``<path>``.
    - SQL trailers (``in SQL: ...``) that embed the original query are stripped.
    - The result is capped at ``_MAX_DETAIL_LEN`` characters.
    """
    msg = str(exc)
    # Strip SQL trailers first (they may contain paths themselves).
    msg = _SQL_TRAILER.sub("", msg)
    # Replace absolute paths.
    msg = hide_paths(msg)
    msg = msg.strip()
    if len(msg) > _MAX_DETAIL_LEN:
        msg = msg[: _MAX_DETAIL_LEN - 3] + "..."
    return msg


def mask_policy(
    schema: dict[str, Any], classification: ClassificationConfig | None
) -> dict[FieldPath, str]:
    """Tagged paths, plus a ``()`` (whole record) category from the pipeline tier.

    ``confidential`` adds none: declared untagged values are shown, undeclared ones
    shaped (via ``field_paths``).
    """
    paths = pii_paths(schema)
    tier = classification.tier if classification else None
    if tier == "confidential":
        return paths
    if tier in ("public", "internal"):
        return {(): SUSPECTED, **paths}
    return {(): RESTRICTED if tier == "restricted" else UNREVIEWED, **paths}


def _is_meta(path: FieldPath) -> bool:
    return len(path) == 1 and path[0] in META_COLUMNS


def _tagged(paths: dict[FieldPath, str], path: FieldPath, *, meta: bool = False) -> str | None:
    """Category if *path* is tagged or sits under a tagged path.

    DET meta stays visible only when *meta* (DET-written bronze rows): raw source rows
    may carry their own ``__filename`` etc.
    """
    for i in range(len(path), 0, -1):
        cat = paths.get(path[:i])
        if cat:
            return cat
    if meta and path and _is_meta(path[:1]):
        return None
    return paths.get(())


def _has_tagged_below(paths: dict[FieldPath, str], path: FieldPath) -> bool:
    n = len(path)
    return any(len(p) > n and p[:n] == path for p in paths)


def _pattern(text: str) -> str:
    pattern = re.sub(r"\d", "9", re.sub(r"[^\W\d_]", "a", text))
    if len(pattern) > _SHAPE_MAX:
        pattern = pattern[:_SHAPE_MAX] + f"…(len={len(text)})"
    return pattern


def shape(value: Any) -> str:
    if isinstance(value, bool):
        return "[shape:bool]"
    return f"[shape:{_pattern(str(value))}]"


def suspect(value: Any) -> bool:
    """Whether *value* (or anything inside it, incl. JSON text) matches a PII pattern."""
    if isinstance(value, dict):
        return any(suspect(v) for v in value.values())
    if isinstance(value, list):
        return any(suspect(v) for v in value)
    if isinstance(value, str) and (parsed := _json_container(value)) is not None:
        return suspect(parsed)
    return value_pattern(value) is not None


def mask(value: Any, category: str) -> Any:
    if value is None:
        return None
    if category == SUSPECTED:
        return f"[redacted:{SUSPECTED}]" if suspect(value) else value
    return shape(value) if category in SHAPE_ONLY else f"[redacted:{category}]"


def _json_container(value: str) -> Any:
    try:
        parsed = json.loads(value)
    except ValueError:
        return None
    return parsed if isinstance(parsed, (dict, list)) else None


def touches_pii(paths: dict[FieldPath, str], path: Iterable[Any]) -> str | None:
    """Category if an error at *path* could quote a tagged value (at, under, or above it)."""
    parts = tuple(str(p) for p in path if not isinstance(p, int))
    cat = _tagged(paths, parts) if parts else paths.get(())
    if cat and cat not in _SOFT:
        return cat
    # A tagged child beats a table-wide category (the pattern scan would miss names).
    return "pii" if _has_tagged_below(paths, parts) else cat


_REDACTED = f"[redacted:{SUSPECTED}]"
_EMAIL_IN_TEXT = re.compile(r"[^@\s'\"<>()]+@[^@\s'\"<>()]+\.[A-Za-z]{2,}")
_IPV4_IN_TEXT = re.compile(r"(?<![\w.])(?:\d{1,3}\.){3}\d{1,3}(?!\w|\.\d)")
_DATE = re.compile(
    r"((?<![\d-])\d{4}-(?:0[1-9]|1[0-2])-(?:0[1-9]|[12]\d|3[01])(?!\d|-\d)"
    r"(?:[T ]\d{2}:\d{2}(?::\d{2}(?:\.\d+)?)?(?:Z|[+-]\d{2}:\d{2})?)?)"
)
_NUMBER_IN_TEXT = re.compile(r"(?<![\w.])[+(]?\d[\d ().-]{5,}\d(?!\w)")


def redact_patterns(text: str) -> str:
    """Redact emails, phone and card numbers, and IPv4 addresses inside *text*."""

    def number(match: re.Match[str]) -> str:
        # Neighbouring numbers match as one, so try each run of words in it.
        words = match[0].split()
        runs = (
            " ".join(words[i:j])
            for i in range(len(words))
            for j in range(i + 1, min(i + 8, len(words)) + 1)
        )
        return _REDACTED if any(map(value_pattern, runs)) else match[0]

    text = _IPV4_IN_TEXT.sub(_REDACTED, _EMAIL_IN_TEXT.sub(_REDACTED, text))
    parts = _DATE.split(text)  # every second part is a date
    parts[::2] = [_NUMBER_IN_TEXT.sub(number, part) for part in parts[::2]]
    return "".join(parts)
