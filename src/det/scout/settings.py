"""What a person can choose about a source, in plain names, and where each is saved."""

from __future__ import annotations

import re
import string
from collections.abc import Mapping
from typing import Any, Literal
from urllib.parse import urlsplit

from pydantic import BaseModel, ConfigDict, Field

from det.errors import DetConfigError
from det.runtime.secrets import looks_like_secret_name
from det.scout.journal import Kind
from det.scout.plan import url_host
from det.scout.secret_names import is_setting

# "AKIA..." and other bare keys can look like a name, so an underscore is needed too.
_KEY_ADVICE = (
    "key_name is the name a key is saved under, such as ACME_API_KEY: capital letters, digits "
    "and at least one underscore. Never put the key itself here or in the chat."
)
# Parameter and header names that hold a key.
_CREDENTIAL = re.compile(
    r"(api|access|auth|subscription|private|client|app|account)[-_]?key"
    r"|(api|access|auth|bearer|private|session|refresh|id)[-_]?token"
    r"|^(key|pw|sign)$|secret|passw|pwd|authorization|cookie|credential",
    re.IGNORECASE,
)
_KEY_WORDS = {"token", "auth", "jwt", "sig", "signature"}
# page_token and the like mark a place in the answer.
_PAGE_WORDS = {"page", "paging", "pagination", "next", "continuation", "cursor", "sync", "start"}
_HEADER_NAME = re.compile(r"[A-Za-z0-9!#$%&'*+.^_`|~-]+")
_WORD = re.compile(r"[A-Z]?[a-z]+|[A-Z]+(?![a-z])")
# A key for some APIs, and a plain id for others: its length tells.
_APP_ID = re.compile(r"^app[-_]?id$", re.IGNORECASE)
_APP_KEY_LENGTH = 20

# For each way of paging: the details it needs or can take, and dlt's name for each.
_PAGING_NEEDS: dict[str, dict[str, str]] = {
    "auto": {},
    "single_page": {},
    "header_link": {},
    "json_link": {"next_at": "next_url_path"},
    "cursor": {"next_at": "cursor_path", "param": "cursor_param"},
    "offset": {"param": "offset_param", "size_param": "limit_param", "page_size": "limit"},
    "page_number": {"param": "page_param", "first_page": "base_page"},
}
_PAGING_TAKES = {"offset": {"total_at": "total_path"}, "page_number": {"total_at": "total_path"}}


class Paging(BaseModel):
    """How the API splits a long answer into pages."""

    model_config = ConfigDict(extra="forbid")

    how: Literal[
        "auto", "single_page", "header_link", "json_link", "cursor", "offset", "page_number"
    ] = Field(
        description="auto: work it out. header_link: a Link header. json_link: the answer holds "
        "the next address (next_at). cursor: the answer holds a marker (next_at) to send back "
        "(param). offset: skip records (param, size_param, page_size). page_number: param, "
        "first_page"
    )
    next_at: str | None = Field(
        default=None,
        min_length=1,
        description="Where next address or marker is, e.g. meta.next",
    )
    param: str | None = Field(
        default=None, min_length=1, description="Parameter for the marker, offset or page number"
    )
    size_param: str | None = Field(
        default=None, min_length=1, description="Parameter for the page size, e.g. limit"
    )
    page_size: int | None = Field(default=None, ge=1, description="Records per page")
    first_page: int | None = Field(default=None, ge=0, description="Usually 1, sometimes 0")
    total_at: str | None = Field(
        default=None,
        min_length=1,
        description="Where the total is: of records for offset, of pages for page_number. "
        "Without it, a pull stops at the first empty page",
    )


class DateFilter(BaseModel):
    """The query parameters that limit an answer to some dates."""

    model_config = ConfigDict(extra="forbid")

    start: str = Field(min_length=1, description="Parameter for the first day, e.g. since")
    end: str | None = Field(
        default=None,
        description="Parameter for the day after the last one. "
        "Without it, samples of different days replace each other",
    )
    format: Literal["date", "iso"] = Field(default="date", description="2026-01-31, or with a time")


class Settings(BaseModel):
    """Only the settings given are changed. ``null`` clears one."""

    model_config = ConfigDict(extra="forbid")

    website: str | None = Field(
        default=None,
        min_length=1,
        description="Where the API lives, e.g. https://api.example.com",
    )
    path: str | None = Field(
        default=None,
        min_length=1,
        description="The part after the website, e.g. /v1/orders or /users/{id}",
    )
    path_values: dict[str, str] | None = Field(
        default=None, description="Values for the {names} in path"
    )
    query: dict[str, str | int | float | bool] | None = Field(
        default=None, description="Fixed query parameters, e.g. {state: open}. Never a key"
    )
    headers: dict[str, str] | None = Field(
        default=None, description="Fixed request headers. Never a key"
    )
    key_name: str | None = Field(
        default=None,
        min_length=1,
        description="Name the API key is saved under, e.g. ACME_API_KEY. null if the API is "
        "public. Never the key itself",
    )
    records_at: str | None = Field(
        default=None,
        min_length=1,
        description="Where the list of records is in the answer, e.g. data.items. null if the "
        "answer is the list",
    )
    paging: Paging = Field(default=Paging(how="auto"))
    max_pages: int = Field(
        default=10,
        ge=1,
        le=100,
        description="Safety limit for the data team's pulls, which fail if there are more pages. "
        "scout_pull doesn't use it",
    )
    date_filter: DateFilter | None = Field(default=None, description="null if it has none")
    field_names: Literal["tidy", "original"] = Field(
        default="tidy",
        description="tidy: small letters and _ only. original: as the API sends them, with each "
        "nested group kept in one column, for when two would get the same tidy name",
    )


_SAVED_AS = {
    "website": "base_url",
    "path": "path",
    "path_values": "path_params",
    "query": "params",
    "headers": "headers",
    "key_name": "auth_env",
    "records_at": "record_path",
    "paging": "paginator",
    "max_pages": "max_pages",
    "date_filter": "interval_params",
}
_KINDS: dict[str, Kind] = {
    "key_name": "connect",
    "records_at": "record_path",
    "paging": "pagination",
    "max_pages": "pagination",
    "field_names": "naming",
}
# Not an option of the source, unlike the rest.
NAMING_KEY = "bronze.naming.style"
_STYLES = {"tidy": "snake_case", "original": "identity"}
# DET can't split a group into columns if a name in it isn't tidy. null: no limit.
_SPLIT_KEY = "dbt.stg.flatten.depth"
REST_NAMES = tuple(_SAVED_AS.values())
NEW_SOURCE: dict[str, Any] = {"base_url": None, "path": None, "paginator": "auto", "max_pages": 10}


def to_config(settings: Settings) -> dict[str, Any]:
    """The given source options under the names DET uses, checked."""
    given = settings.model_dump(exclude_unset=True, exclude={"field_names"})
    if given.get("website"):
        given["website"] = _website(given["website"])
    if path := given.get("path"):
        given["path"] = path = path.strip()
        check_path(path)
    if any(not value.strip() for value in (given.get("path_values") or {}).values()):
        raise DetConfigError("A value in path_values can't be empty.", code="scout_path")
    if given.get("records_at"):
        _check_place("records_at", given["records_at"])
    for name in ("query", "headers"):
        for key, value in (given.get(name) or {}).items():
            if _holds_key(key, str(value), header=name == "headers"):
                raise DetConfigError(
                    f"{name} can't hold a key or password, and {key!r} looks like one. Scout "
                    "sends a saved key as a bearer token: set key_name instead. If this API "
                    "takes its key another way, Scout can't use it yet.",
                    code="scout_key_in_settings",
                )
    for key, value in (given.get("headers") or {}).items():
        if not _HEADER_NAME.fullmatch(key) or value != value.strip() or not _plain(value):
            raise DetConfigError(
                f"The header {key!r} can't be sent. A name needs letters, digits or dashes, and a "
                "value needs plain characters on one line.",
                code="scout_header",
            )
    if name := given.get("key_name"):
        # Doesn't repeat the value: it could be a real key.
        if not looks_like_secret_name(name) or "_" not in name or name != name.strip():
            raise DetConfigError(_KEY_ADVICE, code="scout_key_name")
        if is_setting(name):
            raise DetConfigError(
                f"{name} is one of DET's own settings. Choose another name for the key.",
                code="scout_key_name",
            )
    if settings.date_filter:  # with its format, because DET's own default is another one
        given["date_filter"] = dates = settings.date_filter.model_dump(exclude_none=True)
        if dates["start"] == dates.get("end"):
            raise DetConfigError(
                "date_filter needs a different parameter for start and end. If the API takes a "
                "single date, give only start.",
                code="scout_date_filter",
            )
    if "paging" in given:
        given["paging"] = _paginator(settings.paging)
    for name in ("path_values", "query", "headers"):
        if name in given:
            given[name] = given[name] or {}
    if "query" in given:  # requests would send True, which many APIs don't know
        given["query"] = {
            k: str(v).lower() if isinstance(v, bool) else v for k, v in given["query"].items()
        }
    return {_SAVED_AS[name]: value for name, value in given.items()}


def _plain(text: str) -> bool:
    return text.isascii() and text.isprintable()


def _holds_key(name: str, value: str, *, header: bool) -> bool:
    """Whether a parameter or header looks like it holds a key, going mostly by its name."""
    if _CREDENTIAL.search(name) or (_APP_ID.search(name) and len(value) >= _APP_KEY_LENGTH):
        return True
    words = {word.lower() for word in _WORD.findall(name)}
    if header:  # stricter: sort_key is a common parameter, but not a header
        return bool(words & (_KEY_WORDS | {"key"}))
    return bool(words & _KEY_WORDS) and not words & _PAGE_WORDS


def naming_config(settings: Settings) -> dict[str, Any]:
    """What ``field_names`` changes in the pipeline, if given."""
    if "field_names" not in settings.model_fields_set:
        return {}
    return {
        NAMING_KEY: _STYLES[settings.field_names],
        _SPLIT_KEY: 0 if settings.field_names == "original" else None,
    }


def plain_naming(style: Any) -> dict[str, Any]:
    """The setting for DET's naming *style*. Empty if it was never chosen."""
    names = {saved: name for name, saved in _STYLES.items()}
    return {"field_names": names.get(style, style)} if style is not None else {}


def from_config(overrides: Mapping[str, Any]) -> dict[str, Any]:
    """Saved settings under their plain names. A setting never chosen is left out."""
    found = {name: overrides[key] for name, key in _SAVED_AS.items() if key in overrides}
    if "paging" in found:
        found["paging"] = plain_paging(found["paging"])
    return found


def kind(settings: Settings) -> Kind:
    kinds: set[Kind] = {_KINDS.get(name, "request") for name in settings.model_fields_set}
    return kinds.pop() if len(kinds) == 1 else "request"


def missing_path_values(saved: Mapping[str, Any]) -> list[str]:
    values = saved.get("path_values") or {}
    names = dict.fromkeys(_placeholders(saved.get("path") or ""))
    return [name for name in names if not str(values.get(name, "")).strip()]


def _paging_names(how: str) -> dict[str, str]:
    return _PAGING_NEEDS.get(how, {}) | _PAGING_TAKES.get(how, {})


def _paginator(paging: Paging) -> str | dict[str, Any]:
    """The paginator for DET, refused here if a pull could not use it."""
    given = paging.model_dump(exclude_none=True, exclude={"how"})
    names = _paging_names(paging.how)
    missing = [name for name in _PAGING_NEEDS[paging.how] if name not in given]
    extra = [name for name in given if name not in names]
    if missing or extra:
        said = f"needs {', '.join(missing)}" if missing else f"doesn't take {', '.join(extra)}"
        raise DetConfigError(
            f"{paging.how} paging {said}. Look in the API's documentation.", code="scout_paging"
        )
    if not names:
        return paging.how
    spec = {"type": paging.how} | {names[name]: value for name, value in given.items()}
    if "total_at" in names:  # dlt would look for "total", and fail without it
        spec.setdefault("total_path", None)
    for name in ("next_at", "total_at"):
        if name in given:
            _check_place(name, given[name])
    return spec


def _check_place(name: str, place: str) -> None:
    from dlt.common import jsonpath  # noqa: PLC0415

    try:
        jsonpath.compile_path(place)
    except Exception as exc:
        raise DetConfigError(
            f"{name} must be a place in the answer, such as meta.next.", code="scout_place"
        ) from exc


def plain_paging(spec: Any) -> Any:
    """``_paginator`` reversed. Anything Scout didn't write is returned as it is."""
    if isinstance(spec, str):
        return {"how": spec}
    if not isinstance(spec, dict) or spec.get("type") not in _PAGING_NEEDS:
        return spec
    names = {saved: name for name, saved in _paging_names(spec["type"]).items()}
    return {"how": spec["type"]} | {
        names.get(key, key): value
        for key, value in spec.items()
        if key != "type" and value is not None
    }


def _website(url: str) -> str:
    url = url.strip()
    _refuse_spaces("website", url)
    url_host(url)  # refuses an address that could mislead
    try:
        _ = urlsplit(url).port
    except ValueError as exc:
        raise DetConfigError(
            "The number after the : in website must be 65535 or less.", code="scout_website"
        ) from exc
    if "?" in url or "#" in url:
        raise DetConfigError(
            "website can't hold a ? or #. Put what comes after the ? in query.",
            code="scout_website",
        )
    if "{" in url or "}" in url:
        raise DetConfigError(
            "website can't hold a {name}. Put that part of the address in path.",
            code="scout_website",
        )
    scheme, _, rest = url.partition("://")
    return f"{scheme.lower()}://{rest.rstrip('/')}"


def _refuse_spaces(name: str, text: str) -> None:
    # urlsplit drops line breaks, so url_host doesn't see them.
    if re.search(r"[\s\x00-\x1f\x7f]", text):
        raise DetConfigError(f"{name} can't hold spaces or line breaks.", code="scout_spaces")


def check_path(path: str) -> None:
    """Raise if a pull couldn't use *path*."""
    _refuse_spaces("path", path)
    if not path.startswith("/") or path.startswith("//") or "?" in path or "#" in path:
        raise DetConfigError(
            "path must start with one / and can't hold a ? or #. Put what comes after the ? in "
            "query.",
            code="scout_path",
        )
    try:
        names = _placeholders(path)
        plain = all(not spec and not conv for _, _, spec, conv in string.Formatter().parse(path))
    except ValueError:
        names, plain = [], False
    if not plain or not all(name.isidentifier() for name in names):
        raise DetConfigError(
            "Each {name} in path needs a simple name in matching braces, such as {user_id}.",
            code="scout_path",
        )


def _placeholders(path: str) -> list[str]:
    return [name for _, name, _, _ in string.Formatter().parse(path) if name is not None]
