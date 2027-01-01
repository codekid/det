"""``scout_report``: write the report for the data team, once the person agrees."""

from __future__ import annotations

import fcntl
import getpass
import hashlib
import json
from collections.abc import Iterator, Mapping, Sequence
from contextlib import contextmanager
from dataclasses import asdict, dataclass, field, replace
from datetime import date
from functools import cache
from itertools import islice
from pathlib import Path
from typing import Any
from urllib.parse import unquote
from uuid import uuid4

import anyio.to_thread
from mcp.server.mcpserver import Context
from mcp.types import InputRequiredResult

from det.errors import DetConfigError
from det.logging import scrub_secrets
from det.runtime.approval import claim_approval, consume_approval, create_approval
from det.scout.confirm import confirm_report, declined, kept_in
from det.scout.journal import Entry, Journal
from det.scout.look import Result
from det.scout.looks import progress
from det.scout.report.build import EXAMPLES, contents
from det.scout.report.partial import Partial
from det.scout.report.render import (
    ADDRESS,
    HIDDEN,
    INCOMPLETE,
    README,
    SPEC,
    clean,
    cleaned,
    open_questions,
    render,
)
from det.scout.report.revisions import (
    CHANGES,
    Revision,
    from_saved,
    render_changes,
    revise,
    still_open,
    texts,
    unique,
    with_texts,
)
from det.scout.report.spec import SourceSpec, to_yaml
from det.scout.report.transform import ACCEPTANCE, make_checks, make_sql, sql_file
from det.scout.run import (
    ScoutRunError,
    drop_keys,
    find_leaks,
    keep_for_answer,
    keep_keys,
    scrubbed,
)
from det.scout.samples import Sample, left_over
from det.scout.samples import saved as saved_samples
from det.scout.sandbox import refuse_links
from det.scout.session import Session
from det.scout.tools import find_setup, only_settings
from det.scout.workspace import Workspace

REPORT_COMMAND = "scout-report"
_IF_STUCK = (
    "If that can't be done, offer the person a report of what is known so far: call scout_report "
    "with incomplete, which says why."
)
_MAX_QUESTIONS = 20
_MAX_LENGTH = 500


@dataclass(frozen=True)
class Draft:
    """What the person is asked about. A yes only counts while this stays the same."""

    content: str  # a digest of all but the date, so that a new day changes nothing
    files: tuple[tuple[str, str], ...] = field(compare=False)
    partial: bool  # whether the source couldn't be finished
    sampled: bool  # whether there is a sample to go by
    compared: bool  # whether there is any, so also one made with other settings
    key_unread: bool  # whether there may be a saved key that Scout couldn't look for
    fields: int
    examples: int  # records in it, without their values
    asked: tuple[str, ...]  # the open questions of the person or the AI
    dropped: tuple[str, ...]  # those of the last report that aren't in this one
    questions: tuple[str, ...]  # with those Scout added
    hidden: bool  # whether something was taken out of the text
    kept: tuple[str, ...]  # parts of the request that hold a personal value of the sample
    # What may be in the files even if it is also a personal value. The first holds today's date.
    explained: tuple[str, ...] = field(compare=False)
    request: tuple[str, ...]
    there: tuple[tuple[str, str], ...]  # its files now, with a digest of what is in them
    carried: tuple[str, ...]  # open questions kept from an incomplete report by a whole one
    revised: bool  # whether something changed since the last report, for its list of changes
    follows: str  # a digest of what Scout noted about the report before this one
    adds: str  # what the data team asked for, if it is new in this one
    first: bool = field(compare=False)
    # For ``report.json``: what to compare the next report with, and what this one was.
    noted: dict[str, Any] = field(compare=False)
    before: dict[str, Any] = field(compare=False)
    team_asked: str = field(compare=False)
    edited: tuple[str, ...]  # its files that someone changed since

    @property
    def holds(self) -> str:
        """What there is of the data itself."""
        if not self.sampled:
            return "no fields and no records"
        if not self.examples:
            return "no records"
        records = f"{self.examples} example record{'' if self.examples == 1 else 's'}"
        return f"{records} with every value replaced"


async def report(
    workspace: Workspace,
    ctx: Context,
    source: str,
    questions: Sequence[str] | None,
    incomplete: str | None = None,
    team_asked: str | None = None,
) -> Result:
    """*questions*: None keeps those of the last report.

    *incomplete*: why the source can't be finished. Only then is a report without a sample written.
    *team_asked*: what the data team asked for after the last one.
    """
    session, _, _, left = await anyio.to_thread.run_sync(find_setup, workspace, source, {})
    keep_keys(session, again=ctx.request_state is not None)
    asking = False
    try:
        result = await _report(session, ctx, source, left, questions, incomplete, team_asked)
        asking = isinstance(result, InputRequiredResult)  # the app calls again with the answer
        return result
    finally:
        if asking:
            keep_for_answer(session)
        else:
            drop_keys(session)


async def _report(
    session: Session,
    ctx: Context,
    source: str,
    left: str | None,
    questions: Sequence[str] | None,
    incomplete: str | None,
    team_asked: str | None,
) -> Result:
    if incomplete is not None and not 0 < len(incomplete.strip()) <= _MAX_LENGTH:
        raise DetConfigError(
            f"Say in incomplete why the source can't be finished, in up to {_MAX_LENGTH} "
            "characters.",
            code="scout_report_incomplete",
        )
    if team_asked is not None and not 0 < len(team_asked.strip()) <= _MAX_LENGTH:
        raise DetConfigError(
            f"Say in team_asked what the data team asked for, in up to {_MAX_LENGTH} characters.",
            code="scout_report_team_asked",
        )
    if left and incomplete is None:
        return {
            "message": f"{source} isn't set up yet, so there is no report.",
            "next_step": f"{left} {_IF_STUCK}",
        }
    given = questions or ()
    if len(given) > _MAX_QUESTIONS or any(len(q) > _MAX_LENGTH for q in given):
        raise DetConfigError(
            f"Give at most {_MAX_QUESTIONS} open questions of up to {_MAX_LENGTH} characters.",
            code="scout_report_questions",
        )
    if incomplete is not None and await anyio.to_thread.run_sync(left_over, session):
        return {
            "message": "An earlier reset wasn't finished, so nothing was written.",
            "next_step": "Offer to finish it with scout_reset, then ask for the report again.",
        }
    draft = await _draft(session, questions, incomplete, team_asked)
    if draft is None:
        return {
            "message": f"There is no sample of {source} made with its current settings, so there "
            "is nothing to report on yet.",
            "next_step": f"Offer to get one with scout_pull. {_IF_STUCK}",
        }
    if incomplete is not None and not draft.partial:
        return {
            "message": f"{source} is set up and has a sample, so its report can be a whole one. "
            "Nothing was written.",
            "next_step": "Call scout_report without incomplete. Give what is missing as open "
            "questions.",
        }
    if team_asked is not None and draft.first:
        return {
            "message": f"There is no earlier report about {source} that the data team could have "
            "asked about. Nothing was written.",
            "next_step": "Call scout_report without team_asked. If their request is still open, "
            "give it as an open question.",
        }
    if await anyio.to_thread.run_sync(_up_to_date, session, draft):
        await anyio.to_thread.run_sync(_note_hidden, session, draft)
        already = "The report is up to date already"
        if team_asked is not None:
            already += ", and says what the data team asked for"
        return _written(session, draft, f"{already}.")
    agreed = await confirm_report(session, ctx, draft)
    if isinstance(agreed, InputRequiredResult):
        return agreed
    if not agreed:
        return declined("no report was written")
    # Someone may have marked a field meanwhile, or changed a setting.
    if ctx.request_state is None:
        now = await _draft(session, questions, incomplete, team_asked)
        if now != draft:
            raise _changed()
    await _refuse_leaks(session, draft)
    await anyio.to_thread.run_sync(_write, session, draft)
    return _written(session, draft, _did(draft))


def _changed() -> ScoutRunError:
    return ScoutRunError(
        "Something about the source or its report changed meanwhile, so no report was written. Ask "
        "again.",
        code="scout_plan_changed",
    )


def _did(draft: Draft) -> str:
    what = INCOMPLETE if draft.partial else "the report"
    return f"{'Updated' if draft.there else 'Wrote'} {what}."


async def _draft(
    session: Session,
    questions: Sequence[str] | None,
    incomplete: str | None = None,
    team_asked: str | None = None,
) -> Draft | None:
    """The report as it would be now. None without a sample to go by, unless it is *incomplete*."""
    last = await anyio.to_thread.run_sync(_last, session)
    # Those of the last report again: a field may have been marked since.
    old: tuple[Revision, ...] = last["revisions"]
    given = [incomplete or "", team_asked or last["asked"], *(questions or ()), *last["questions"]]
    before = [last["why"] or "", *last["reported"], *texts(old)]
    found = await contents(
        session.workspace,
        session.source_id,
        given,
        earlier=before,
        partial=incomplete is not None,
        hidden=last["hidden"],
    )
    spec, entries = found.spec, found.entries
    if spec.sample is None and incomplete is None:
        return None
    partial = None
    missing = found.missing
    if found.key_unread:  # a whole report can't be written then
        missing += ("Check this report for the saved key",)
    if incomplete is not None and (missing or spec.sample is None):
        partial = Partial(found.texts[0], missing, progress(entries), found.own_code)
    samples: list[Sample] = []
    if spec.sample:
        saved = await anyio.to_thread.run_sync(saved_samples, session)
        samples = sorted(saved, key=lambda one: one.start)
    # Settings can't hold a key, but one may have been put in the file by hand.
    spec = cleaned(SourceSpec(**scrubbed(spec.model_dump())))
    checked = iter(found.texts)
    why, wants = islice(checked, 2)
    # Two can be the same once something in them is hidden.
    new = unique(islice(checked, len(questions or ())))
    earlier = unique(islice(checked, len(last["questions"])))
    asked = tuple(q for q in new if q) if questions is not None else earlier
    why_before = next(checked)
    reported = unique(islice(checked, len(last["reported"])))
    old = with_texts(old, checked)
    since, was_partial = _reported(last, entries)
    today = date.today().isoformat()
    revisions = old
    if since is not None:
        latest = revise(
            today,
            entries,
            since,
            asked=wants,
            questions=(reported, asked),
            partial=(was_partial, partial is not None),
            why=(None if last["why"] is None else why_before, why),
        )
        # The same request with nothing else new is a repeated call.
        repeated = old and old[-1].asked == wants and not replace(latest, asked="")
        revisions = still_open((*old, latest) if latest and not repeated else old, asked)
    spec_text = to_yaml(spec)
    revised = bool(revisions)
    undated = render(spec, entries, samples, asked, date.min, partial, revised=revised)
    changes = render_changes(revisions) if revisions else ""
    # Without the days, so that waiting for an answer until after midnight changes nothing.
    changes_undated = render_changes([replace(one, day="") for one in revisions])
    more = [(SPEC, spec_text)]
    if spec.acceptance:
        more.append((ACCEPTANCE, make_checks(spec, samples)))
    for name, records in scrubbed(found.examples).items():
        more.append((name, json.dumps(records, indent=2, ensure_ascii=False) + "\n"))
    if spec.transforms and (sql := make_sql(session.source_id, spec.fields, spec.masking)):
        more.append((sql_file(session.source_id), sql))
    content = _digest(json.dumps([undated, more, asked, changes_undated]).encode())
    if changes:
        more.append((CHANGES, changes))
    readme = render(spec, entries, samples, asked, date.today(), partial, revised=revised)
    there = await anyio.to_thread.run_sync(_there, session)
    return Draft(
        content=content,
        files=((README, readme), *more),
        partial=partial is not None,
        sampled=spec.sample is not None,
        compared=found.compared,
        key_unread=found.key_unread,
        fields=len(spec.fields),
        examples=sum(one.shown for one in spec.examples),
        asked=asked,
        dropped=tuple(q for q in earlier if q not in asked),
        questions=tuple(open_questions(spec, asked, partial)),
        carried=earlier if was_partial and partial is None and questions is None else (),
        revised=len(revisions) > len(old),
        follows=last["digest"],
        adds=revisions[-1].asked if len(revisions) > len(old) else "",
        first=since is None,
        noted={
            "questions": asked,
            "revisions": [asdict(one) for one in revisions],
            "why": why,
            "partial": partial is not None,
            "upto": entries[-1].seq if entries else 0,
            "hidden": found.hidden,
        },
        before={
            "questions": reported,
            "revisions": [asdict(one) for one in old],
            "why": None if last["why"] is None else why_before,
            "partial": was_partial,
            "upto": since,
        },
        team_asked=wants,
        hidden=HIDDEN in (undated + changes).replace("\\", ""),
        kept=found.kept,
        explained=(*_explained(spec, samples, partial), *(one.day for one in revisions)),
        request=tuple(unquote(one.model_dump_json()) for one in spec.requests),
        there=there,
        edited=tuple(name for name, digest in there if digest != last["files"].get(name)),
    )


def _reported(last: Mapping[str, Any], entries: Sequence[Entry]) -> tuple[int | None, bool]:
    """The last step that the report before this one knew, None if this is the first, and whether
    that one was incomplete."""
    if "upto" in last:
        return last["upto"], last["partial"]
    # Written before Scout noted this.
    reports = [e for e in entries if e.kind == "report"]
    return (reports[-1].seq, INCOMPLETE in reports[-1].summary) if reports else (None, False)


def _explained(
    spec: SourceSpec, samples: Sequence[Sample], partial: Partial | None
) -> tuple[str, ...]:
    """What a report says anyway: its fields, its numbers and Scout's own words."""
    names = [name for one in spec.fields for name in (one.path, one.column) if name]
    counts = [spec.sample.records] if spec.sample else []
    counts += [one.of for one in spec.examples] + [one.rows for one in samples]
    days = [day for one in samples for day in one.days]
    return (
        spec.source.name,
        (spec.records and spec.records.at) or "",
        *names,
        *map(str, counts),
        *days,
        date.today().isoformat(),
        (partial and partial.failed_on) or "",
        *_own_words(),
    )


@cache
def _own_words() -> tuple[str, ...]:
    """The code that writes the files, which holds every sentence of its own in them."""
    folder = Path(__file__).parent
    return tuple(path.read_text(encoding="utf-8") for path in sorted(folder.glob("*.py")))


async def _refuse_leaks(session: Session, draft: Draft) -> None:
    """The last look at the files, after everything that should have taken values out."""
    files = dict(draft.files)
    found: list[str] = []
    if draft.compared:
        samples = await anyio.to_thread.run_sync(saved_samples, session)
        plain = await anyio.to_thread.run_sync(only_settings, session)
        found = await find_leaks(
            session,
            samples,
            settings_only=plain,
            files=files,
            explained=draft.explained,
            request=draft.request,
            sampled=draft.sampled,
            without_key=draft.partial,
        )
    # Making the draft has made the keys known here.
    found += [name for name, text in files.items() if _has_key_or_address(text)]
    if found:
        names = " and ".join(sorted(set(found)))
        raise ScoutRunError(
            f"Scout stopped before it wrote the report: {names} would have held something "
            "personal from the sample, or a key. Nothing was written or changed. This is a fault "
            "in Scout, so tell whoever looks after it.",
            code="scout_report_leak",
        )


def _has_key_or_address(text: str) -> bool:
    plain = text.replace("\\", "").replace(HIDDEN, " ")
    addresses = (match[0] for match in ADDRESS.finditer(plain))
    # An example record shows one as aaa@aaa.aa.
    return scrub_secrets(plain) != plain or any(set(one) - set("a9@%.+-_") for one in addresses)


def _list(session: Session) -> Path:
    return session.dir / "report.json"


def _digest(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def _last(session: Session) -> dict[str, Any]:
    """What Scout noted about the report it wrote last."""
    text = _list(session).read_bytes() if _list(session).is_file() else b""
    digest = _digest(text)
    hidden: dict[str, str] = {}  # kept if something else can't be read
    try:
        noted = json.loads(text)
        # Also from one that was cut off: its files may have been written.
        hidden = dict((noted.get("finished") or noted).get("hidden", {}))
        # Cut off after the last thing that counts: the journal says that it was written.
        if finished := noted.get("finished"):
            entries = Journal(session).entries()
            if any(e.kind == "report" and e.seq > finished["upto"] for e in entries):
                noted = finished
        # If it was cut off, the one before it is still what the next is compared with.
        before = noted.get("before", noted)
        found = {
            "digest": digest,
            "files": dict(noted["files"]),
            "content": str(noted["content"]),
            "questions": tuple(clean(str(q)) for q in noted["questions"]),
            "asked": str(noted.get("asked", "")),
            "reported": tuple(clean(str(q)) for q in before["questions"]),
            "revisions": from_saved(before.get("revisions", ())),
            "why": before.get("why"),
            "hidden": hidden,
        }
        return found | {name: before[name] for name in ("upto", "partial") if name in before}
    except (ValueError, KeyError, TypeError, AttributeError):
        nothing = {"questions": (), "asked": "", "reported": (), "revisions": (), "why": None}
        return {"digest": digest, "files": {}, "content": "", "hidden": hidden} | nothing


def _there(session: Session) -> tuple[tuple[str, str], ...]:
    sql = sql_file(session.source_id)
    names = (README, CHANGES, SPEC, ACCEPTANCE, sql, *sorted(set(EXAMPLES.values())))
    paths = [(name, session.report_dir / name) for name in names]
    return tuple((name, _digest(path.read_bytes())) for name, path in paths if path.exists())


def _up_to_date(session: Session, draft: Draft) -> bool:
    there = {name for name, _ in draft.there} == {name for name, _ in draft.files}
    return there and not draft.edited and _last(session)["content"] == draft.content


def _note_hidden(session: Session, draft: Draft) -> None:
    """The report can be the same although something new was hidden for it, such as in a question
    that was given again in full."""
    with _writing(session):
        last = _last(session)
        if last["digest"] == draft.follows and last["hidden"] != draft.noted["hidden"]:
            noted = json.loads(_list(session).read_bytes())
            noted = noted.get("finished") or noted
            _replace({_list(session): json.dumps(noted | {"hidden": draft.noted["hidden"]})})


@contextmanager
def _writing(session: Session) -> Iterator[None]:
    """One report of a source at a time: each app runs a Scout of its own."""
    with (session.dir / "report.lock").open("a") as fh:
        fcntl.flock(fh, fcntl.LOCK_EX)
        yield


def _write(session: Session, draft: Draft) -> None:
    refuse_links(session)
    with _writing(session):
        # Another app may have written one since the last look, and its changes would be lost.
        if _last(session)["digest"] != draft.follows or _there(session) != draft.there:
            raise _changed()
        _write_all(session, draft)


def _write_all(session: Session, draft: Draft) -> None:
    root, settings, folder = session.workspace.root, session.settings(), session.report_dir
    digests = {name: _digest(text.encode()) for name, text in draft.files}
    argv = ["report", session.source_id, "--to", str(folder)]
    for name, digest in digests.items():
        argv += ["--file", f"{name}={digest}"]
    approval = create_approval(
        root,
        command=REPORT_COMMAND,
        argv=argv,
        approved_by=f"{getpass.getuser()}@scout",
        settings=settings,
        source="scout",
    )["id"]
    claim_approval(root, REPORT_COMMAND, argv, approval, require=True, settings=settings)
    texts: dict[Path, str | None] = {folder / name: text for name, text in draft.files}
    # One that this report no longer has, such as SQL that doesn't work any more.
    texts.update({path: None for name, _ in draft.there if (path := folder / name) not in texts})
    for path in texts:
        path.parent.mkdir(parents=True, exist_ok=True)
    # Until the end no report counts as up to date, so that the next call finishes the job if this
    # one is cut off: writes the report again, and records it.
    begun = {"files": _last(session)["files"], "content": "", "before": draft.before}
    noted = draft.noted | {"files": digests, "content": draft.content}
    begun |= {"questions": draft.asked, "asked": draft.team_asked, "finished": noted}
    _replace({_list(session): json.dumps(begun)})
    _replace(texts)
    consume_approval(root, approval, settings=settings)
    Journal(session).append(
        "report",
        _did(draft),
        by="user",
        approval=approval,
    )
    _replace({_list(session): json.dumps(noted)})


def _replace(texts: Mapping[Path, str | None]) -> None:
    """Replace all of the files, or none. None deletes one.

    Not written into: one could be a hard link to someone else's file.
    """
    staged = {path: path.with_name(f".{path.name}.{uuid4().hex}.tmp") for path in texts}
    before = {path: path.read_bytes() if path.exists() else None for path in texts}
    done: list[Path] = []
    try:
        for path, tmp in staged.items():
            if (text := texts[path]) is not None:
                tmp.write_bytes(text.encode())
        for path, tmp in staged.items():
            if texts[path] is None:
                path.unlink(missing_ok=True)
            else:
                tmp.replace(path)
            done.append(path)
    except BaseException:
        for path in done:
            if (old := before[path]) is None:
                path.unlink(missing_ok=True)
            else:
                staged[path].write_bytes(old)
                staged[path].replace(path)
        raise
    finally:
        for tmp in staged.values():
            tmp.unlink(missing_ok=True)


def _written(session: Session, draft: Draft, what: str) -> dict[str, Any]:
    folder = session.report_dir
    lists = f"It lists {draft.fields} field{'' if draft.fields == 1 else 's'} and holds"
    if not draft.sampled:
        lists = "It says where Scout stopped and what is known so far. It holds"
    message = f"{what} {lists} {draft.holds}. It is in the folder {folder}."
    read = f"{README} in it is the page to read"
    it = "it"
    if CHANGES in dict(draft.files):
        read += f", that {CHANGES} can hold older texts that aren't on that page any more"
        it = "both, and look for names in them,"
    steps = [
        f"Tell the person where the report is, that {read}, and what is still open. Ask them to "
        f"read {it} before they send that folder to their data team. Only that folder: the rest of "
        f"{session.workspace.root} holds real data."
    ]
    if draft.partial:
        steps.append(
            "Say that it is incomplete, and what the data team would have to find out. If it can "
            "be finished later, scout_report without incomplete replaces it."
        )
    gone = [name for name, _ in draft.there if name not in dict(draft.files)]
    if gone:
        message += f" Deleted {' and '.join(gone)}, which the report no longer has."
    if draft.revised:
        message += f" {CHANGES} says what changed since the last one."
    if draft.carried:
        steps.append(
            "These open questions were kept from the incomplete report: "
            f"{' / '.join(draft.carried)} Go through them with the person. If one doesn't fit any "
            "more, call scout_report with only the others as open_questions."
        )
    if draft.dropped:
        steps.append(
            "These open questions of the last report are no longer in it: "
            f"{' / '.join(draft.dropped)} Tell the person. If one is still open, give all again."
        )
    if draft.hidden:
        what = "looks like a key, an email address or a number of a person"
        if draft.compared:
            what += ", or that is in a personal field of the sample,"
        message += f" Something that {what} was replaced by [hidden]."
        steps.append(
            "Ask them to check the places that say [hidden]. If one was whom to ask, suggest "
            "naming a team or a role instead."
        )
    if draft.kept:
        message += f" It still holds a personal value of the sample, in {kept_in(draft.kept)}."
        steps.append(
            "Tell them that the request needs that value, so it stays, and ask whether a value of "
            "no one's in particular would do instead."
        )
    return {
        "message": message,
        "next_step": " ".join(steps),
        "folder": str(folder),
        "files": [name for name, _ in draft.files],
        "open_questions": list(draft.questions),
    }
