"""``scout_report``: write the report for the data team, once the person agrees."""

from __future__ import annotations

import getpass
import hashlib
import json
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from datetime import date
from functools import cache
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
from det.scout.journal import Journal
from det.scout.look import Result
from det.scout.report.build import EXAMPLES, contents
from det.scout.report.render import (
    ADDRESS,
    HIDDEN,
    README,
    SPEC,
    clean,
    cleaned,
    open_questions,
    render,
)
from det.scout.report.spec import SourceSpec, to_yaml
from det.scout.report.transform import ACCEPTANCE, make_checks, make_sql, sql_file
from det.scout.run import ScoutRunError, find_leaks, scrubbed
from det.scout.samples import Sample
from det.scout.samples import saved as saved_samples
from det.scout.sandbox import refuse_links
from det.scout.session import Session
from det.scout.tools import find_setup, only_settings
from det.scout.workspace import Workspace

REPORT_COMMAND = "scout-report"
_MAX_QUESTIONS = 20
_MAX_LENGTH = 500


@dataclass(frozen=True)
class Draft:
    """What the person is asked about. A yes only counts while this stays the same."""

    content: str  # a digest of all but the date, so that a new day changes nothing
    files: tuple[tuple[str, str], ...] = field(compare=False)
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
    edited: tuple[str, ...]  # its files that someone changed since

    @property
    def holds(self) -> str:
        """What there is of the data itself."""
        if not self.examples:
            return "no records"
        records = f"{self.examples} example record{'' if self.examples == 1 else 's'}"
        return f"{records} with every value replaced"


async def report(
    workspace: Workspace, ctx: Context, source: str, questions: Sequence[str] | None
) -> Result:
    """*questions*: None keeps those of the last report."""
    session, _, _, left = await anyio.to_thread.run_sync(find_setup, workspace, source, {})
    if left:
        return {"message": f"{source} isn't set up yet, so there is no report.", "next_step": left}
    given = questions or ()
    if len(given) > _MAX_QUESTIONS or any(len(q) > _MAX_LENGTH for q in given):
        raise DetConfigError(
            f"Give at most {_MAX_QUESTIONS} open questions of up to {_MAX_LENGTH} characters.",
            code="scout_report_questions",
        )
    draft = await _draft(session, questions)
    if draft is None:
        return {
            "message": f"There is no sample of {source} made with its current settings, so there "
            "is nothing to report on yet.",
            "next_step": "Offer to get one with scout_pull.",
        }
    if await anyio.to_thread.run_sync(_up_to_date, session, draft):
        return _written(session, draft, "The report is up to date already.")
    agreed = await confirm_report(session, ctx, draft)
    if isinstance(agreed, InputRequiredResult):
        return agreed
    if not agreed:
        return declined("no report was written")
    # Someone may have marked a field meanwhile, or changed a setting.
    if ctx.request_state is None and await _draft(session, questions) != draft:
        raise ScoutRunError(
            "Something about the source changed while waiting for an answer, so no report was "
            "written. Ask again.",
            code="scout_plan_changed",
        )
    await _refuse_leaks(session, draft)
    await anyio.to_thread.run_sync(_write, session, draft)
    return _written(session, draft, f"{'Updated' if draft.there else 'Wrote'} the report.")


async def _draft(session: Session, questions: Sequence[str] | None) -> Draft | None:
    """The report as it would be now. None without a sample to go by."""
    last = await anyio.to_thread.run_sync(_last, session)
    # Those of the last report again: a field may have been marked since.
    given = [*(questions or ()), *last["questions"]]
    found = await contents(session.workspace, session.source_id, given)
    spec, entries = found.spec, found.entries
    if spec.sample is None:
        return None
    samples = sorted(
        await anyio.to_thread.run_sync(saved_samples, session), key=lambda one: one.start
    )
    # Settings can't hold a key, but one may have been put in the file by hand.
    spec = cleaned(SourceSpec(**scrubbed(spec.model_dump())))
    new = len(questions or ())
    earlier = tuple(found.texts[new:])
    asked = tuple(q for q in found.texts[:new] if q) if questions is not None else earlier
    spec_text = to_yaml(spec)
    undated = render(spec, entries, samples, asked, date.min)
    more = [(SPEC, spec_text), (ACCEPTANCE, make_checks(spec, samples))]
    for name, records in scrubbed(found.examples).items():
        more.append((name, json.dumps(records, indent=2, ensure_ascii=False) + "\n"))
    if spec.transforms and (sql := make_sql(session.source_id, spec.fields, spec.masking)):
        more.append((sql_file(session.source_id), sql))
    there = await anyio.to_thread.run_sync(_there, session)
    return Draft(
        content=_digest(json.dumps([undated, more, asked]).encode()),
        files=((README, render(spec, entries, samples, asked, date.today())), *more),
        fields=len(spec.fields),
        examples=sum(one.shown for one in spec.examples),
        asked=asked,
        dropped=tuple(q for q in earlier if q not in asked),
        questions=tuple(open_questions(spec, asked)),
        hidden=HIDDEN in undated.replace("\\", ""),
        kept=found.kept,
        explained=_explained(spec, samples),
        request=tuple(unquote(one.model_dump_json()) for one in spec.requests),
        there=there,
        edited=tuple(name for name, digest in there if digest != last["files"].get(name)),
    )


def _explained(spec: SourceSpec, samples: Sequence[Sample]) -> tuple[str, ...]:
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
    samples = await anyio.to_thread.run_sync(saved_samples, session)
    plain = await anyio.to_thread.run_sync(only_settings, session)
    found = await find_leaks(
        session,
        samples,
        settings_only=plain,
        files=files,
        explained=draft.explained,
        request=draft.request,
    )
    # Reading the samples has made the keys known here.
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
    try:
        noted = json.loads(_list(session).read_text(encoding="utf-8"))
        return {
            "files": dict(noted["files"]),
            "content": str(noted["content"]),
            "questions": tuple(clean(str(q)) for q in noted["questions"]),
        }
    except (FileNotFoundError, ValueError, KeyError, TypeError):
        return {"files": {}, "content": "", "questions": ()}


def _there(session: Session) -> tuple[tuple[str, str], ...]:
    names = (README, SPEC, ACCEPTANCE, sql_file(session.source_id), *sorted(set(EXAMPLES.values())))
    paths = [(name, session.report_dir / name) for name in names]
    return tuple((name, _digest(path.read_bytes())) for name, path in paths if path.exists())


def _up_to_date(session: Session, draft: Draft) -> bool:
    there = {name for name, _ in draft.there} == {name for name, _ in draft.files}
    return there and not draft.edited and _last(session)["content"] == draft.content


def _write(session: Session, draft: Draft) -> None:
    refuse_links(session)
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
    begun = {"files": _last(session)["files"], "content": "", "questions": draft.asked}
    _replace({_list(session): json.dumps(begun)})
    _replace(texts)
    consume_approval(root, approval, settings=settings)
    Journal(session).append(
        "report",
        f"{'Updated' if draft.there else 'Wrote'} the report.",
        by="user",
        approval=approval,
    )
    noted = {"files": digests, "content": draft.content, "questions": draft.asked}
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
    message = f"{what} It lists {draft.fields} field{'' if draft.fields == 1 else 's'} and holds "
    message += f"{draft.holds}. It is in the folder {folder}."
    steps = [
        "Tell the person where the report is, that README.md in it is the page to read, and what "
        "is still open. Ask them to read it before they send that folder to their data team. Only "
        f"that folder: the rest of {session.workspace.root} holds real data."
    ]
    gone = [name for name, _ in draft.there if name not in dict(draft.files)]
    if gone:
        message += f" Deleted {' and '.join(gone)}, which the report no longer has."
    if draft.dropped:
        steps.append(
            "These open questions of the last report are no longer in it: "
            f"{' / '.join(draft.dropped)} Tell the person. If one is still open, give all again."
        )
    if draft.hidden:
        message += (
            " Something that looks like a key, an email address or a number of a person, or that "
            "is in a personal field of the sample, was replaced by [hidden]."
        )
        steps.append("Ask them to check the places that say [hidden].")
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
