"""``README.md`` of a report: what a data team needs to build a pipeline, in any tool.

Everything comes from the spec, the journal and the list of samples. Only the purpose, the reasons
and some questions are written by the person or the AI, so ``clean`` looks through those.
"""

from __future__ import annotations

import re
from collections.abc import Sequence
from datetime import date, timedelta
from typing import Any

from det.logging import scrub_secrets
from det.runtime.masking import redact_patterns
from det.scout.journal import Entry
from det.scout.looks import progress
from det.scout.report.partial import Partial
from det.scout.report.spec import (
    Cursor,
    Dates,
    LinkHeader,
    Mask,
    NextUrl,
    Offset,
    PageNumber,
    Paging,
    Request,
    SinglePage,
    SourceSpec,
    SpecField,
    Unknown,
    Value,
)
from det.scout.report.transform import ACCEPTANCE, mask_around
from det.scout.samples import Sample

README, SPEC, CHANGES = "README.md", "source-spec.yaml", "CHANGELOG.md"
_REDACTED = re.compile(r"\[redacted[^\]]*\]")
_MARKDOWN = re.compile(r"([\\`*_\[\]<>|#~])")
_TYPES = {
    "string": "text",
    "integer": "whole number",
    "number": "number",
    "boolean": "true or false",
    "object": "group",
    "array": "list",
}
_KINDS = {
    "direct": "name or contact detail",
    "online_id": "online account or device",
    "financial": "bank, card or tax number",
    "credential": "password or key",
    "special": "health or other sensitive data",
    "criminal": "criminal record",
    "location": "place or address",
    "quasi": "personal trait",
    "free_text": "free text, which can mention anyone",
    "personal": "personal data",
}
_UNKNOWN: dict[Unknown, str] = {
    "auth": "How do you sign in to this API?",
    "requests": "Which address does the data come from? The source has code of its own, so its "
    "settings don't tell.",
    "path_values": "Which values belong in the address?",
    "query": "Some query parameters couldn't be written down here. Which are they?",
    "dates": "How do you ask this API for some days only?",
    "paging": "How do you get the next page? The sample was made without a chosen way.",
    "records": "Where is the list of records in the answer?",
    "fields": "Which fields does a record have?",
}
# The same without a sample.
_UNKNOWN_YET: dict[Unknown, str] = {
    "requests": "What is the API's address?",
    "paging": "How do you get the next page?",
}
INCOMPLETE = "the incomplete report"  # how the journal and the person are told of one
_NO_SAMPLE = "Not known: there is no sample made with these settings."
# What Scout did, told without its own words for the steps of a pull.
_STOPPED = re.compile(r"^A pull stopped \([^)]*\): ")
_CUT_OFF = re.compile(r"^A pull was cut off \([^)]*\)\.")


ADDRESS = re.compile(r"(?<![\w.+-])[\w.+-]+(?:@|%40)[\w-]+(?:\.[\w-]+)*\.[A-Za-z]{2,}")
_DATE = re.compile(r"(\d{4}-\d\d-\d\d(?:[T ][\d:.+Z-]+)?|\b\d{1,2}[./-]\d{1,2}[./-]\d{4}\b)")
_DIGITS = re.compile(r"(?<![\w.,/-])[+(]*\d(?:[ ().-]{0,2}\d){6,14}(?!\w)")
_AMOUNT = re.compile(r"\d{1,7}|\d{1,3}(?:[.,]\d{3})+|(?:19|20)\d\d(?: (?:19|20)\d\d)+")
HIDDEN = "[hidden]"


def clean(text: str) -> str:
    """What a person or the AI wrote, on one line and without keys, addresses or phone numbers.

    DET's own pattern only knows phone numbers of ten digits or more. Here a number too many may go:
    the text is for people, and they are told.
    """

    def number(match: re.Match[str]) -> str:
        return match[0] if _AMOUNT.fullmatch(match[0]) else HIDDEN

    parts = _DATE.split(without_known(text))  # every second part is a date
    parts[::2] = [_DIGITS.sub(number, part) for part in parts[::2]]
    return "".join(parts)


def without_known(text: str) -> str:
    """For text that Scout made from settings, where a long number can be an id."""
    text = " ".join(text.split())
    # It looks for keys such as ?token=… only next to a whole address.
    if (scrubbed := scrub_secrets(f"x:// {text}").removeprefix("x:// ")) != text:
        text = scrubbed.replace("***", HIDDEN)
    return _REDACTED.sub(HIDDEN, redact_patterns(ADDRESS.sub(HIDDEN, text)))


def cleaned(spec: SourceSpec) -> SourceSpec:
    """As it goes into the report: its purpose is free text, and its request may hold an address.

    Numbers in the request stay, because they can be ids it needs.
    """

    def hide(value: Any) -> Any:
        if isinstance(value, str):
            return ADDRESS.sub(HIDDEN, value)
        if isinstance(value, list):
            return [hide(one) for one in value]
        if not isinstance(value, dict):
            return value
        found: dict[str, Any] = {}
        for name, one in value.items():
            shown, number = hide(name), 2
            while shown in found:  # two addresses as names
                shown, number = f"{hide(name)} {number}", number + 1
            found[shown] = hide(one)
        return found

    names = ("url", "path_values", "query", "headers")
    requests = [
        one.model_copy(update={name: hide(getattr(one, name)) for name in names})
        for one in spec.requests
    ]
    purpose = spec.source.purpose
    source = spec.source.model_copy(update={"purpose": clean(purpose) if purpose else None})
    return spec.model_copy(update={"requests": requests, "source": source})


def render(
    spec: SourceSpec,
    entries: Sequence[Entry],
    samples: Sequence[Sample],
    questions: Sequence[str],
    today: date,
    partial: Partial | None = None,
    *,
    revised: bool = False,
) -> str:
    """*questions* are those the person or the AI still has. Scout adds its own. *revised*: whether
    there is a list of changes.

    *partial*: why there may be no sample, or no finished setup.
    """
    assert partial or spec.sample  # noqa: S101 - the tool wants one first
    by = f"Written by DET Scout on {today.isoformat()}, "
    by += "from a small sample of the data." if spec.sample else "without a sample of the data."
    parts = [
        [
            f"# {_text(spec.source.name)}",
            f"{by} [{SPEC}]({SPEC}) has the same facts for programs to read.",
        ],
        _where_it_stopped(spec, partial) if partial else [],
        _summary(spec),
        _access(spec, partial),
        _extraction(spec, samples, partial),
        _steps(entries),
        [*_fields(spec), *_examples(spec)],
        _personal(spec),
        _checked(spec, samples),
        _open(spec, questions, partial),
        [
            "## 9. Files",
            f"- `{README}`: this page",
            *([f"- `{CHANGES}`: what changed since the first report"] if revised else []),
            f"- `{SPEC}`: the request, the fields and the personal data, for programs"
            if spec.sample
            else f"- `{SPEC}`: what is known, and what isn't, for programs",
            *(f"- `{one.file}`: what records look like" for one in spec.examples),
            *(
                f"- `{one.file}`: SQL that turns raw records into a table with the columns above"
                for one in spec.transforms
            ),
            *(
                [f"- `{ACCEPTANCE}`: checks that a finished pipeline should pass"]
                if spec.acceptance
                else []
            ),
        ],
    ]
    return "\n".join(_spaced([line for part in parts for line in part])) + "\n"


def _spaced(lines: list[str]) -> list[str]:
    """A blank line between blocks, but none inside a list or a table."""
    out: list[str] = []
    for line in lines:
        same = out and line[:1] == out[-1][:1] and line[:1] in ("|", "-", "1")
        if out and not (same and not line.startswith("#")):
            out.append("")
        out.append(line)
    return out


def _where_it_stopped(spec: SourceSpec, partial: Partial) -> list[str]:
    steps = [*partial.missing, *([] if spec.sample else ["Get a sample"])]
    lines = [
        "## Discovery incomplete",
        "Scout couldn't finish looking at this source, so this page only says what is known so "
        "far.",
        f"- **Not done:** {'; '.join(steps)}",
    ]
    if problem := partial.so_far.problem:
        since = ""
        if partial.so_far.worked_since:
            since = " A look at the API worked after that."
        elif partial.so_far.changed:
            since = " The settings were changed since, and not tried again."
        lines.append(
            f"- **What went wrong last, on {partial.failed_on}:** {_told(problem)}.{since}"
        )
    else:
        lines.append("- **What went wrong:** Scout noted no failure.")
    lines.append(f"- **Why it stopped there:** {_text(partial.reason)}")
    if not spec.sample:
        lines.append(
            "- **Missing from this report:** the fields, which of them are personal, what records "
            "look like, the SQL and the checks"
        )
    return lines


def _summary(spec: SourceSpec) -> list[str]:
    purpose = spec.source.purpose
    if not spec.sample:
        return [
            "## 1. Summary",
            f"**What it is for:** {_text(purpose) if purpose else 'not written down'}",
            f"**What there is:** {_NO_SAMPLE}",
        ]
    return [
        "## 1. Summary",
        f"**What it is for:** {_text(purpose) if purpose else 'not written down'}",
        f"**What there is:** {_count(len(spec.fields), 'field')} found in "
        f"{_count(spec.sample.records if spec.sample else 0, 'sampled record')}. "
        "The sample can't show how much data there is in total.",
    ]


def _access(spec: SourceSpec, partial: Partial | None) -> list[str]:
    lines = ["## 2. Source and access"]
    if spec.requests:
        lines.append(f"**Address:** {_code(spec.requests[0].url)}")
    if spec.auth is None:
        lines.append("**Signing in:** not found out, see [open questions](#8-open-questions).")
    elif partial and not spec.sample and not partial.so_far.worked:
        how = (
            "without a key"
            if spec.auth.type == "none"
            else "with a key in the header `Authorization: Bearer <key>`, which isn't in here"
        )
        lines.append(f"**Signing in:** set up {how}. Scout hasn't confirmed that this works.")
    elif spec.auth.type == "none":
        lines.append("**Signing in:** not needed.")
    else:
        lines.append(
            "**Signing in:** send a key in the header `Authorization: Bearer <key>`. The key is "
            "not in this report. Get one of your own for the pipeline."
        )
    lines.append(
        "Scout doesn't look for rate limits or terms of use. Check the API's documentation."
    )
    return lines


def _extraction(spec: SourceSpec, samples: Sequence[Sample], partial: Partial | None) -> list[str]:
    lines = ["## 3. How to get the data"]
    if not spec.sample:
        lines.append(
            "The API answered a request with these settings, but there is no sample made with them."
            if partial and partial.so_far.worked
            else "These are the settings so far. Scout hasn't confirmed that they work."
        )
    if not spec.requests:
        own_code = partial is None or partial.own_code
        why = "this source has code of its own" if own_code else "the address isn't complete"
        lines.append(f"Not found out: {why}.")
    for request in spec.requests:
        lines += _request(request, spec.unknown)
    if spec.records is not None:
        at = spec.records.at
        lines.append(
            f"**Records:** the list at {_code(at)} in the answer."
            if at
            else "**Records:** the answer itself is the list."
        )
    if not spec.sample:
        return lines
    lines += ["**What was sampled:**", "| Days | Records | Pages |", "| --- | --- | --- |"]
    lines += [f"| {_days(one)} | {one.rows} | {one.pages or 'unknown'} |" for one in samples]
    return lines


def _request(request: Request, unknown: Sequence[Unknown]) -> list[str]:
    lines = [f"**Request:** {_code(f'{request.method} {request.url}')}"]
    for title, values in (
        ("Values in the address", request.path_values),
        ("Query", request.query),
        ("Headers", request.headers),
    ):
        if values:
            lines.append(f"**{title}:**")
            lines += [f"- {_code(name)}: {_value(value)}" for name, value in values.items()]
    if request.dates:
        lines.append(f"**Some days only:** {_dates(request.dates)}")
    elif "dates" not in unknown:
        lines.append("**Some days only:** not set up, so every request asks for everything.")
    if request.paging:
        lines.append(f"**Next page:** {_paging(request.paging)}")
    else:
        lines.append("**Next page:** not found out, see [open questions](#8-open-questions).")
    return lines


def _dates(dates: Dates) -> str:
    form = "2026-01-31" if dates.format == "date" else "2026-01-31T00:00:00+00:00"
    start = f"{_code(dates.start_param)} is the first day, written like {_code(form)}."
    if dates.end_param:
        return f"{start} {_code(dates.end_param)} is the day after the last one."
    return f"{start} There is no last day, so later data can come too."


def _paging(paging: Paging) -> str:
    match paging:
        case SinglePage():
            return "there is none. One request gets everything."
        case LinkHeader():
            return "its address is in the response header `Link`, as `rel=next`."
        case NextUrl():
            return f"its address is in the answer, at {_code(paging.next_at)}."
        case Cursor():
            return (
                f"send the marker at {_code(paging.next_at)} back as {_code(paging.param)}. "
                "Stop when there is none."
            )
        case Offset():
            return (
                f"{_code(paging.offset_param)} is how many records to skip, from 0. "
                f"{_code(paging.size_param)} is the page size: {paging.page_size} was used. "
                f"{_stop(paging.total_at, 'records')}"
            )
        case PageNumber():
            return (
                f"{_code(paging.param)} is the page number, from {paging.first_page}. "
                f"{_stop(paging.total_at, 'pages')}"
            )


def _stop(total_at: str | None, what: str) -> str:
    if total_at:
        return f"The number of {what} is in the answer, at {_code(total_at)}."
    return "Stop at an empty page."


def in_place(entries: Sequence[Entry]) -> list[Entry]:
    """The steps that still count.

    None that was undone, that saved again what was there already, or that wrote the report.
    """
    gone = {e.undoes for e in entries} | {e.replaces for e in entries}
    return [
        e
        for e in entries
        if e.undoes is None
        and e.seq not in gone
        and (e.changes or e.kind in ("pull", "error", "sandbox"))
    ]


def changed_since(entries: Sequence[Entry], report: Entry) -> bool:
    """Whether what the report says about the source's history would differ now."""
    then = [e for e in entries if e.seq <= report.seq]
    # Only an incomplete one says how looks at the API went.
    if INCOMPLETE in report.summary and progress(then) != progress(entries):
        return True

    def purpose(some: Sequence[Entry]) -> str | None:
        return next((e.summary for e in reversed(some) if e.kind == "purpose"), None)

    return in_place(then) != in_place(entries) or purpose(then) != purpose(entries)


def _steps(entries: Sequence[Entry]) -> list[str]:
    lines = [
        "## 4. Steps taken",
        "Setting names are Scout's own. Steps that were undone are left out.",
    ]
    lines += [f"1. {_step(entry)}" for entry in in_place(entries)]
    return lines


def _step(entry: Entry) -> str:
    return _escape(told_step(entry))


def told_step(entry: Entry) -> str:
    """A step and why, before anything in it is escaped."""
    # The reason of a pull is about DET's receipts.
    why = f" Why: {clean(entry.reason)}" if entry.reason and entry.kind != "pull" else ""
    who = " (worked out by the AI)" if entry.changes and entry.by == "scout" else ""
    return f"{_plain(entry)}{who}.{why}"


def _told(entry: Entry) -> str:
    return _escape(_plain(entry))


def _plain(entry: Entry) -> str:
    """What happened, without the full stop."""
    what = _CUT_OFF.sub("Getting a sample was cut off.", entry.summary)
    return without_known(_STOPPED.sub("Getting a sample stopped. ", what)).rstrip(".")


def _fields(spec: SourceSpec) -> list[str]:
    if not spec.sample:
        return ["## 5. Fields", _NO_SAMPLE]
    lines = [
        "## 5. Fields",
        "Names are the API's own. A dot goes into a group, and `[]` into each item of a list. "
        "“Always there” only goes by the sample.",
        "| Field | Suggested column | Type | Always there | Personal |",
        "| --- | --- | --- | --- | --- |",
    ]
    for field in spec.fields:
        lines.append(
            f"| {_cell(field.path)} | {_cell(field.column) if field.column else '–'} "
            f"| {_type(field)} | {'yes' if field.always_present else 'no'} "
            f"| {_personal_word(field.path, spec.masking)} |"
        )
    if left_out := spec.sample.names_left_out if spec.sample else 0:
        lines.append(
            f"{_count(left_out, 'more field')} left out, because the name has unusual "
            "characters or may be data itself."
        )
    return lines


def _examples(spec: SourceSpec) -> list[str]:
    if not spec.sample:
        return []
    if not spec.examples:
        return ["There are no example records here, because they are too long."]
    lines = [
        "**What records look like**, with every value replaced: a letter by `a`, a digit by "
        "`9`, true or false by `bool`, and personal data by `[redacted:…]` with its kind. An "
        "unusual symbol is `*`, and a text with only symbols is `symbols`. Long lists and "
        "texts are cut short. Numbers are in quotes only here: the table above has the real "
        "types.",
    ]
    for one in spec.examples:
        where = {
            "first": "of the first page",
            "middle": "of a page in the middle",
            "last": "of the last page"
            if one.ended
            else "of the last page in the sample. There may be more pages",
            "only": "in the newest sample",
        }[one.page]
        lines.append(
            f"- [{one.file}]({one.file}): {one.shown} of {_count(one.of, 'record')} {where}"
        )
    lines.append(
        "These are only the records. Scout doesn't save the rest of an answer, empty pages or "
        "errors."
    )
    return lines


def _type(field: SpecField) -> str:
    return " or ".join(_TYPES[one] for one in field.types) or "always empty"


def _personal_word(path: str, masks: Sequence[Mask]) -> str:
    mask = mask_around(path, masks)
    return "" if mask is None else "yes" if mask.confirmed else "maybe"


def _personal(spec: SourceSpec) -> list[str]:
    lines = ["## 6. Personal data"]
    if not spec.sample:
        return [*lines, f"{_NO_SAMPLE} Check every field before you use the data."]
    if not spec.masking:
        lines.append("No field was marked as personal. That is only a guess, so check them all.")
        return lines
    lines += [
        "“Yes” was said by the person who asked for the data. “Maybe” is a guess from names and "
        "values. A guess can miss some, so check every field. A group covers all that is in it.",
        "| Field | Kind | Personal | How to protect it |",
        "| --- | --- | --- | --- |",
    ]
    for mask in spec.masking:
        kind = _KINDS.get(mask.category, "personal data")
        lines.append(
            f"| {_cell(mask.path)} | {kind} | {'yes' if mask.confirmed else 'maybe'} "
            f"| {mask.rule or 'not decided'} |"
        )
    return lines


def _checked(spec: SourceSpec, samples: Sequence[Sample]) -> list[str]:
    if not spec.sample:
        return ["## 7. What was checked", "Nothing: there is no sample to check anything with."]
    records = spec.sample.records
    lines = [
        "## 7. What was checked",
        f"- The request worked, and gave {_count(records, 'record')} in "
        f"{_count(len(samples), 'sample')}.",
        "- The records were saved in tables on the computer of the person who asked, and the "
        "tables passed their basic tests.",
    ]
    if any(one.pages > 1 for one in samples):
        lines.append("- Going to the next page worked.")
    elif not any(one.pages for one in samples):
        lines.append("- Scout can't tell how many pages came.")
    elif not any(isinstance(request.paging, SinglePage) for request in spec.requests):
        lines.append("- Going to the next page was **not** seen to work: only one page came.")
    if spec.transforms:
        lines.append(
            f"- The SQL in `{spec.transforms[0].file}` ran on the sample, and its result passed "
            f"the checks in `{ACCEPTANCE}`. It was tried on one kind of database, named in the "
            "file."
        )
    else:
        lines.append("- Scout couldn't make SQL that works on the sample, so there is none here.")
    lines.append(
        "- **Not checked:** the total number of records, fields that are rare, and how the data "
        "changes over time."
    )
    return lines


def _open(spec: SourceSpec, questions: Sequence[str], partial: Partial | None) -> list[str]:
    found = [f"- {_text(question)}" for question in open_questions(spec, questions, partial)]
    return ["## 8. Open questions", *(found or ["Nobody noted any."])]


def open_questions(
    spec: SourceSpec, questions: Sequence[str], partial: Partial | None = None
) -> list[str]:
    """Those given, then what Scout knows is open."""
    found = [q for q in map(clean, questions) if q]
    ask = _UNKNOWN if spec.sample else _UNKNOWN | _UNKNOWN_YET
    if partial and partial.own_code:
        ask = ask | {"requests": _UNKNOWN["requests"]}
    found += [ask[name] for name in spec.unknown if name in ask]
    if any(HIDDEN in one.model_dump_json() for one in spec.requests):
        found.append(
            "An email address in the request was hidden. Which one should the pipeline send?"
        )
    if spec.auth is not None and spec.auth.type == "bearer":
        found.append("Who can give the data team a key of its own, and what may that key read?")
    if guesses := sum(not mask.confirmed for mask in spec.masking):
        found.append(
            f"{_count(guesses, 'field or group', 'fields or groups')} may be personal data, but "
            "nobody has confirmed it. Which are?"
        )
    if any(mask.rule is None for mask in spec.masking):
        found.append(
            "How should personal data be protected: left out, replaced by a code that still "
            "matches, or masked?"
        )
    return list(dict.fromkeys(found))


def _days(sample: Sample) -> str:
    if not sample.dated:
        return "not limited to days"
    first, last = sample.start[:10], date.fromisoformat(sample.end[:10]) - timedelta(days=1)
    return first if first == last.isoformat() else f"{first} to {last.isoformat()}"


def _value(value: Value | list[Value]) -> str:
    if isinstance(value, list):
        return f"{', '.join(_code(one) for one in value)} (send it once for each)"
    return _code(value)


def _text(text: str) -> str:
    """Free text."""
    return _escape(clean(text))


def _escape(text: str) -> str:
    """So that nothing in it works as Markdown or HTML."""
    return _MARKDOWN.sub(r"\\\1", text)


def _code(value: object) -> str:
    text = " ".join(str(value).split())
    if not text:
        return "(empty)"
    if "`" not in text:
        return f"`{text}`"
    fence = "`" * (max(map(len, re.findall("`+", text))) + 1)
    return f"{fence} {text} {fence}"


def _cell(value: object) -> str:
    """In a table, where a bar would end the cell even inside code."""
    return _code(value).replace("|", "\\|")


def _count(number: int, one: str, many: str | None = None) -> str:
    return f"{number} {one if number == 1 else many or f'{one}s'}"
