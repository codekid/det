"""``scout_pull``: get a sample of the data into the sandbox, once the person agrees.

A sample stops quietly after a few pages. In production a pull with more pages than
``max_pages`` fails instead, because missing data could go unnoticed there.
"""

from __future__ import annotations

from datetime import date, timedelta
from typing import Any

import anyio.to_thread
from mcp.server.mcpserver import Context
from mcp.types import InputRequiredResult

from det.errors import DetError, error_code
from det.scaffold.onboard import ONBOARD_STEPS
from det.scout.confirm import confirm_and_pull, declined
from det.scout.journal import Journal
from det.scout.look import Result, chosen_days, count, website_problem
from det.scout.plan import PullPlan, url_host
from det.scout.run import recover_interrupted
from det.scout.samples import Sample, run_receipts
from det.scout.samples import saved as saved_samples
from det.scout.session import Session
from det.scout.tools import find_setup, only_settings
from det.scout.workspace import Workspace

_STEPS = {
    "start": "Asking the website",
    "extract": "Got the data",
    "schema": "Worked out the fields",
    "load": "Checked and saved the records",
    "scaffold-dbt": "Prepared the tables",
    "dbt build": "Built and tested the tables",
}
_NEXT = (
    "Then offer to show some records with scout_sample, and to write the report with scout_report."
)


async def pull(
    workspace: Workspace,
    ctx: Context,
    source: str,
    first_day: str | None,
    last_day: str | None,
    pages: int,
) -> Result:
    session, saved, _, left = await anyio.to_thread.run_sync(find_setup, workspace, source, {})
    if left:
        return {"message": f"{source} isn't set up yet, so nothing was pulled.", "next_step": left}
    first, _, end = chosen_days(first_day, last_day)
    plain = await anyio.to_thread.run_sync(only_settings, session)
    await anyio.to_thread.run_sync(recover_interrupted, session)
    earlier: set[str] = set()
    reached: list[str] = []  # empty until the person has agreed and the pull has begun

    async def on_step(number: int, total: int, name: str, _detail: str) -> None:
        if not reached:
            earlier.update(run_receipts(session))
        reached.append(name)
        await ctx.report_progress(number, total, _STEPS.get(name, name))

    def new_receipts() -> list[str]:
        return sorted(run_receipts(session) - earlier)

    def stopped_at() -> str:
        return ("start", *ONBOARD_STEPS)[min(len(reached), len(ONBOARD_STEPS))]

    try:
        done = await confirm_and_pull(
            session,
            ctx,
            interval_start=first.isoformat(),
            interval_end=end.isoformat(),
            pages=pages,
            pii="suggested",  # what scout_preview showed
            settings_only=plain,
            on_step=on_step,
        )
    except DetError as exc:
        if not reached:
            raise
        website = url_host(saved["website"]) if plain else None
        return await anyio.to_thread.run_sync(
            _stopped, session, exc, stopped_at(), website, saved.get("key_name"), new_receipts()
        )
    except BaseException:  # the app gave up waiting, or a bug
        if reached:
            Journal(session).append(
                "error",
                f"A pull was cut off ({stopped_at()}).",
                by="scout",
                receipts=new_receipts(),
            )
        raise
    if isinstance(done, InputRequiredResult):
        return done
    if done is None:
        return declined("nothing was pulled")
    return await anyio.to_thread.run_sync(_pulled, session, done, plain)


def _pulled(session: Session, done: dict[str, Any], plain: bool) -> dict[str, Any]:
    plan: PullPlan = done["plan"]
    got, partial = count(done["rows"], "record"), True
    days = {}
    if plan.dated:
        last = date.fromisoformat(plan.interval_end[:10]) - timedelta(days=1)
        days = {"first_day": plan.interval_start[:10], "last_day": last.isoformat()}
    if not plain:  # its own code decides how much to get
        what, more = f"{got} with the source's own code", "Scout can't tell whether there are more."
    else:
        what = f"a sample of {got} from {count(done['pages'], 'page')}"
        if done["pages"] >= (plan.pages or 0):
            more = "There may be more."
        elif done["pages"] > 1:
            more = f"There were no more pages{' for these days' if days else ''}."
            partial = False
        else:  # wrong paging settings look the same
            more = "Scout found no next page, so either that is all or paging isn't set up right."
    when = f", {' to '.join(dict.fromkeys(days.values()))}" if days else ""
    entry = Journal(session).append(
        "pull",
        f"Pulled {what}{when}. {more}{_replaced(plan, done['replaced'])}",
        by="user",
        approval=done["approval"],
        receipts=done["receipts"],
        reason=None if done["receipts"] else "DET wrote no run receipt.",
    )
    together = ""
    if plan.joins:
        together = (
            f" Together with {count(len(plan.joins), 'earlier sample')}, the tables are built from "
            f"{count(done['total_rows'], 'record')}."
        )
    limits = (
        "Tell the person it is only a sample: it can't show totals, may miss rare fields, and the "
        "first pages may not be typical. "
        if partial and plain
        else ""
    )
    if plain and done["pages"] == 1:
        limits += "Compare the number of records with what the API's documentation or answer says. "
    if days and not plan.bounded:
        limits += (
            "The API isn't told the last day, so the sample may hold later days too, and the next "
            "one replaces it. "
        )
    elif days:
        limits += "To see whether the data differs over time, pull other days too: they add up. "
    folder = session.workspace.root
    if marked := done["personal"]:
        copy = (
            "The saved copy holds the real values, and "
            f"{count(marked, 'field')} {'is' if marked == 1 else 'are'} marked as personal data. "
            f"Tell the person not to share or copy the folder {folder}."
        )
    else:
        copy = "The saved copy holds the real values, including any personal data."
    return {
        "message": f"{entry.summary}{together} It is saved on this computer, and the tables passed "
        f"their tests. {copy}",
        "next_step": f"{limits}{_NEXT}",
        "records": done["rows"],
        "pages": done["pages"] if plain else None,
        "samples": len(plan.joins) + 1,
        "tables": done["tables"],
        "saved_to": str(folder),
        **days,
    }


def _replaced(plan: PullPlan, old: list[Sample]) -> str:
    """For the journal too: the replaced samples are gone from the list."""
    if not old:
        return ""
    if len(plan.overlaps) == len(old):
        why = "some of the days are the same"
    elif any(sample.setup != plan.setup for sample in old):
        why = "made with other settings, or by an older Scout"
    else:
        why = "the source can't be limited to some days"
    days = [
        f"{sample.start[:10]} to {date.fromisoformat(sample.end[:10]) - timedelta(days=1)}"
        for sample in old
        if sample.dated
    ]
    which = f" ({', '.join(days)})" if days else ""
    return f" Replaced {count(len(old), 'earlier sample')}{which}: {why}."


def _stopped(
    session: Session,
    exc: DetError,
    step: str,
    website: str | None,
    key: str | None,
    receipts: list[str],
) -> dict[str, Any]:
    """What a pull that failed on the way says. *exc* holds no source data (``explain``)."""
    code, details = error_code(exc), dict(exc.details)  # also of an error without a code
    step = str(details.get("step") or step)
    found = None
    if step == "extract" and website is not None:
        status, kind = details.get("status"), details.get("type")
        found = website_problem(website, key, status=status, kind=kind)
        if found is None and code == "http_other_host":
            found = {
                "message": f"The next page is on another website than {website}, and Scout only "
                "contacts the one the person agreed to.",
                "next_step": "Look in the API's documentation for a way to get every page from the "
                "same website, then correct paging with scout_set.",
            }
    if found is None and code == "empty_response":
        found = {
            "message": "The API gave no records.",
            "next_step": "Check records_at, the query and the days with the person, then correct "
            "them with scout_set or ask for other days.",
        }
    if found is None:
        found = {
            "message": f"{str(exc).rstrip('.')}.",
            "next_step": "Look in details for what to correct with scout_set, then ask for the "
            "pull again. If you can't tell, say in plain words what stopped it.",
            "details": details,
        }
    # Only where the receipts are: their error text can quote the data.
    Journal(session).append(
        "error", f"A pull stopped ({step}): {found['message']}", by="scout", receipts=receipts
    )
    message = (
        f"The pull didn't finish. {found['message']} Samples from before it are still there."
        if saved_samples(session)
        else f"The pull didn't finish. {found['message']}"
    )
    return found | {"message": message, "stopped_at": step}
