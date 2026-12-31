"""Fill in a ``SourceSpec`` from what Scout has saved about a source."""

from __future__ import annotations

import hashlib
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, replace
from typing import Any

import anyio.to_thread
from pydantic import ValidationError

from det.runtime.secrets import source_secret_names
from det.scout.journal import UNDID, Entry, Journal
from det.scout.report.render import ADDRESS, HIDDEN, clean, without_known
from det.scout.report.spec import (
    SPEC_VERSION,
    Acceptance,
    Auth,
    Cursor,
    Dates,
    Example,
    LinkHeader,
    Mask,
    NextUrl,
    Offset,
    PageNumber,
    Paging,
    Records,
    Request,
    Sample,
    SinglePage,
    Source,
    SourceSpec,
    SpecField,
    Transform,
    Unknown,
    Value,
)
from det.scout.report.transform import ACCEPTANCE, sql_file, table_name
from det.scout.run import learn_keys, read_fields, recover_interrupted
from det.scout.samples import left_over
from det.scout.samples import saved as saved_samples
from det.scout.settings import missing_path_values
from det.scout.tools import find_setup, missing_steps, only_settings
from det.scout.workspace import Workspace

# By the page they are from.
EXAMPLES = {name: f"samples/{name}.json" for name in ("first", "middle", "last")}
EXAMPLES["only"] = EXAMPLES["first"]


async def source_spec(workspace: Workspace, source: str) -> SourceSpec:
    """The spec of *source* as it is set up now. Contacts no website and writes nothing."""
    return (await contents(workspace, source)).spec


@dataclass(frozen=True)
class Contents:
    """What a report is made from. Nothing in it repeats a personal value of the samples, except
    for what the request needs."""

    spec: SourceSpec
    examples: dict[str, list[Any]]  # the records in the files it names
    entries: list[Entry]
    texts: list[str]  # those given, then the earlier ones
    kept: tuple[str, ...]  # the parts of the request that hold a personal value
    missing: tuple[str, ...]  # steps of the setup that aren't done
    own_code: bool
    compared: bool  # whether there was any sample to compare the texts with
    key_unread: bool  # whether there may be a saved key that Scout couldn't look for
    hidden: dict[str, str]  # texts in which something was hidden, by the ``_text_id`` they had


async def contents(
    workspace: Workspace,
    source: str,
    texts: Sequence[str] = (),
    *,
    earlier: Sequence[str] = (),
    partial: bool = False,
    hidden: Mapping[str, str] | None = None,
) -> Contents:
    """*texts*: what else the person or the AI wrote for the report. *earlier*: texts of a report
    before it, which may also be about settings. *partial*: go without a sample or a key that can be
    read. *hidden*: the ``hidden`` of the last report. Someone may write the same again, and the
    journal has the values, but their sample may be gone."""
    session, settings, _, _ = await anyio.to_thread.run_sync(find_setup, workspace, source, {})
    await anyio.to_thread.run_sync(recover_interrupted, session)
    plain = await anyio.to_thread.run_sync(only_settings, session)
    entries = await anyio.to_thread.run_sync(Journal(session).entries)
    size = len(entries)
    raw = [*(e.reason or "" for e in entries), *(e.summary for e in entries), *texts, *earlier]
    before = hidden or {}

    def written() -> list[str]:
        """What someone wrote, without keys and addresses."""
        # Those that aren't free text are made from settings, where a long number can be an id.
        summaries = [clean if e.kind == "purpose" else without_known for e in entries]
        how = [*[clean] * size, *summaries, *[clean] * len(texts), *[without_known] * len(earlier)]
        return [one(text) for one, text in zip(how, raw, strict=True)]

    kept = await anyio.to_thread.run_sync(saved_samples, session)
    found: dict[str, Any] = {}
    # A source's own code names its key itself, so that is also run without a sample.
    if (kept or (partial and not plain)) and not await anyio.to_thread.run_sync(left_over, session):
        # The report says these anyway, and a company can be in the data as a person too.
        names = [source, *(day for one in kept for day in one.days)]
        if plain:
            names += [str(settings.get(name) or "") for name in ("website", "records_at")]
        found = await read_fields(
            session,
            kept,
            settings_only=plain,
            texts=written,
            request=_parts(settings) if plain else {},
            names=names,
            without_key=partial,
        )
    elif partial:
        # Also the provider's own names if the API is set as public: a key may have been tried.
        names = source_secret_names(source.partition(".")[0], settings.get("key_name"))
        found["key_unread"] = not await learn_keys(session, names)
    done = found["texts"] if "texts" in found else written()
    # The original was checked, because a value can go beyond what was hidden in it before.
    done = [
        hidden_in_either(text, told, before[known]) if (known := _text_id(text)) in before else told
        for text, told in zip(raw, done, strict=True)
    ]
    now = {
        _text_id(undone + text): undone + told
        for text, told in zip(raw, done, strict=True)
        if HIDDEN in told and told != text
        for undone in ("", UNDID)
    }
    entries = [
        replace(e, reason=reason or None, summary=summary)
        for e, reason, summary in zip(entries, done[:size], done[size : 2 * size], strict=True)
    ]
    purpose = next((e.summary for e in reversed(entries) if e.kind == "purpose"), None)
    return Contents(
        spec=fill_in(source, purpose, settings, found, own_code=not plain),
        examples={EXAMPLES[one["page"]]: one["records"] for one in found.get("pages", [])},
        entries=entries,
        texts=done[2 * size :],
        kept=tuple(found.get("kept", ())),
        missing=await anyio.to_thread.run_sync(missing_steps, session, settings),
        own_code=not plain,
        compared=bool(kept),
        key_unread=found.get("key_unread", False),
        hidden={**before, **now},
    )


def _text_id(text: str) -> str:
    """Tells whether a text is the same as an earlier one, without keeping what was hidden in it."""
    return hashlib.sha256(" ".join(text.split()).encode()).hexdigest()


def hidden_in_either(text: str, one: str, other: str) -> str:
    """*text* without what is hidden in *one* or the *other*, which are both made from it."""
    text = " ".join(text.split())
    spans = [_hidden_spans(text, told) for told in (one, other)]
    if None in spans:  # not made from it after all, so nothing in it is known to be safe
        return HIDDEN
    found, at = "", 0
    for start, end in sorted(span for some in spans for span in some or ()):
        if start > at and (text[at:start].strip() or not found):
            found += text[at:start]
        if end > at:
            found = found if found.endswith(HIDDEN) else found + HIDDEN
            at = end
    return found + text[at:]


def _hidden_spans(text: str, told: str) -> list[tuple[int, int]] | None:
    """From where to where *text* is hidden in *told*. None if that isn't the same text."""
    first, *rest = " ".join(told.split()).split(HIDDEN)
    if not text.startswith(first):
        return None
    spans, at = [], len(first)
    for number, part in enumerate(rest, 1):
        last = number == len(rest)
        start = len(text) - len(part) if last else text.find(part, at + 1)
        if start <= at or not text.startswith(part, start):
            return None
        spans.append((at, start))
        at = start + len(part)
    return spans if at == len(text) else None


def _parts(settings: Mapping[str, Any]) -> dict[str, str]:
    """The request as the report will show it, by what to call each part."""
    parts = {"the path": str(settings.get("path") or "")}
    for what, kind in (
        ("path_values", "path value"),
        ("query", "query parameter"),
        ("headers", "header"),
    ):
        for name, value in (settings.get(what) or {}).items():
            parts[f"the {kind} {name}"] = f"{name} {value}"  # the name can be personal too
    return {label: ADDRESS.sub("", text) for label, text in parts.items()}


def fill_in(
    source: str,
    purpose: str | None,
    settings: Mapping[str, Any],
    found: Mapping[str, Any],
    *,
    own_code: bool = False,
) -> SourceSpec:
    """*settings* are in plain names. *found* describes the samples, and has no
    ``sample`` if there are none, or only some made with other settings.

    A source with *own_code* may ask the API for something else than its settings say.
    """
    unknown: list[Unknown] = []
    auth = None
    if own_code or "key_name" not in settings:
        unknown.append("auth")
    else:
        auth = Auth(type="bearer" if settings["key_name"] else "none")
    requests: list[Request] = []
    if own_code or not settings.get("website") or not settings.get("path"):
        unknown.append("requests")
    else:
        request, left_out = _request(settings)
        requests.append(request)
        unknown.extend(left_out)
        if missing_path_values(settings):
            unknown.append("path_values")
        if requests[0].paging is None:
            unknown.append("paging")
    records = None
    # Never chosen is not the same as the top level, unless a pull has shown that it works.
    if own_code or not ("sample" in found or "records_at" in settings):
        unknown.append("records")
    else:
        records = Records(at=settings.get("records_at"))
    sample = Sample(**found["sample"]) if "sample" in found else None
    if sample is None:
        unknown.append("sample")
    fields = [SpecField(**one) for one in found.get("fields", [])]
    if not fields:
        unknown.append("fields")
    return SourceSpec(
        spec_version=SPEC_VERSION,
        unknown=unknown,
        source=Source(name=source, purpose=purpose),
        auth=auth,
        requests=requests,
        records=records,
        sample=sample,
        fields=fields,
        masking=[Mask(**one, rule=None) for one in found.get("masking", [])],
        examples=[
            Example(
                file=EXAMPLES[one["page"]],
                page=one["page"],
                ended=one["ended"],
                shown=len(one["records"]),
                of=one["of"],
            )
            for one in found.get("pages", [])
        ],
        transforms=[Transform(file=sql_file(source), makes=table_name(source))]
        if found.get("sql_works")
        else [],
        acceptance=Acceptance(file=ACCEPTANCE) if sample else None,
    )


def _request(settings: Mapping[str, Any]) -> tuple[Request, list[Unknown]]:
    """The request, and which parts of it the format can't express.

    Someone may have written those in the file by hand. ``scout_set`` doesn't take them.
    """
    unknown: list[Unknown] = []
    query = {name: _sent(value) for name, value in (settings.get("query") or {}).items()}
    if any(value is None for value in query.values()):
        unknown.append("query")
    dates = settings.get("date_filter")
    if dates and not dates.get("start"):
        unknown.append("dates")
        dates = None
    request = Request(
        method="GET",
        url=str(settings["website"]).rstrip("/") + str(settings["path"]),
        path_values=_texts(settings.get("path_values")),
        query={str(name): value for name, value in query.items() if value is not None},
        headers=_texts(settings.get("headers")),
        dates=Dates(
            start_param=str(dates["start"]),
            end_param=dates.get("end"),
            format="date" if dates.get("format") == "date" else "date-time",
        )
        if dates
        else None,
        paging=_known_paging(settings.get("paging")),
    )
    return request, unknown


def _texts(values: Mapping[str, Any] | None) -> dict[str, str]:
    return {str(name): str(value) for name, value in (values or {}).items()}


def _sent(value: Any) -> Value | list[Value] | None:
    """A query value as the API gets it. None if that can't be told."""
    if isinstance(value, list):
        items = [_sent(item) for item in value]
        plain = [item for item in items if item is not None and not isinstance(item, list)]
        return plain if len(plain) == len(items) else None
    if value is None or isinstance(value, Mapping):
        return None
    # Such as a date, which YAML reads from 2026-01-31.
    return str(value) if isinstance(value, bool) or not isinstance(value, int | float) else value


def _known_paging(saved: Any) -> Paging | None:
    """None if DET works it out by itself, or someone wrote it by hand and left something out."""
    try:
        return _paging(saved)
    except (KeyError, ValidationError):
        return None


def _paging(saved: Any) -> Paging | None:
    how = saved.get("how") if isinstance(saved, Mapping) else None
    if how == "single_page":
        return SinglePage(type="single_page")
    if how == "header_link":
        return LinkHeader(type="link_header")
    if how == "json_link":
        return NextUrl(type="next_url", next_at=saved["next_at"])
    if how == "cursor":
        return Cursor(type="cursor", next_at=saved["next_at"], param=saved["param"])
    if how == "offset":
        return Offset(
            type="offset",
            offset_param=saved["param"],
            size_param=saved["size_param"],
            page_size=saved["page_size"],
            total_at=saved.get("total_at"),
        )
    if how == "page_number":
        return PageNumber(
            type="page_number",
            param=saved["param"],
            first_page=saved["first_page"],
            total_at=saved.get("total_at"),
        )
    return None
