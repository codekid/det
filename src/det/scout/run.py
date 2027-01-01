"""Run a session's pull, or a first look at its API, in a process of its own.

The process gets only the environment Scout chooses.

DET and dbt read several settings straight from the process environment (databases, the
Iceberg catalog, locks), so a run inside the server could reach whatever the user's
environment points at. A fresh process also picks up an edited source plugin, and can be
stopped at any time.
"""

from __future__ import annotations

import fcntl
import json
import os
import signal
import subprocess
import sys
import tempfile
import threading
import time
from collections.abc import AsyncIterator, Awaitable, Callable, Iterator, Mapping, Sequence
from contextlib import asynccontextmanager, contextmanager, nullcontext, suppress
from dataclasses import dataclass, field, replace
from pathlib import Path
from typing import Any, Literal

import anyio
import anyio.to_thread
from anyio.abc import Process
from anyio.streams.buffered import BufferedByteReceiveStream

from det.errors import DetError
from det.logging import get_logger, scrub_secrets
from det.runtime.meta import resolve_interval
from det.runtime.secrets import SecretError, invalidate_secret, secret_status, secret_version
from det.scaffold.onboard import ONBOARD_STEPS, PiiMode
from det.scout.journal import Entry, Journal
from det.scout.plan import PullPlan
from det.scout.samples import (
    STARTED_OVER,
    Sample,
    clear,
    cleared,
    interrupted,
    raw_folder,
    rebuild,
    recover,
    run_receipts,
    saved,
    sort_out,
    unfinished,
)
from det.scout.sandbox import refuse_links
from det.scout.secret_names import hide_value, is_setting
from det.scout.session import Session

logger = get_logger(__name__)

# What a process needs to start and reach the internet. PYTHONPATH may be how det is found.
_PASSED_ON = (
    "PATH",
    "HOME",
    "TMPDIR",
    "LANG",
    "LC_ALL",
    "PYTHONPATH",
    "SSL_CERT_FILE",
    "SSL_CERT_DIR",
    "REQUESTS_CA_BUNDLE",
    "HTTP_PROXY",
    "HTTPS_PROXY",
    "NO_PROXY",
    "http_proxy",
    "https_proxy",
    "no_proxy",
)
_MAX_EVENT_BYTES = 10_000_000  # the texts of a report with a long history come back in one
# Less than an AI app waits for a tool. DET alone would keep trying a website that is down.
_LOOK_SECONDS = 90
_PLAN_SECONDS = 30

# on_step(number, total, name, detail) after each step succeeds.
OnStep = Callable[[int, int, str, str], Awaitable[None]]


class ScoutRunError(DetError):
    """A run failed. ``details["step"]`` names the step, when it got that far."""


def run_env(session: Session, secrets: Sequence[str] = ()) -> dict[str, str]:
    """The environment a run starts with.

    *secrets* names what a plugin reads from the environment itself. The source's own
    credential is not here: the run asks for it (``_credential``).
    """
    env = {name: os.environ[name] for name in _PASSED_ON if name in os.environ}
    if "PYTHONPATH" in env:  # the run starts in another folder
        entries = [p for p in env["PYTHONPATH"].split(os.pathsep) if p]
        env["PYTHONPATH"] = os.pathsep.join(os.path.abspath(p) for p in entries)
    env.update(
        DET_PROJECT_ROOT=str(session.workspace.root),
        DET_LAKE_MODE="local",
        DET_LAKE_PATH=str(session.lake),
        DET_ANALYTICS_DUCKDB=str(session.duckdb_path),
        DET_DBT_TARGET="duckdb",
        DET_ICEBERG_CATALOG="hadoop",  # tables live in the lake folder, not a shared catalog
        DET_LOCK="0",  # pipeline YAML could ask for locks in a shared Postgres
        DO_NOT_TRACK="1",
        NETRC=os.devnull,  # requests would send a login saved there to any website it names
    )
    lookup = session.settings().resolve_secret
    passed: dict[str, str] = {}
    for name in secrets:
        _check_name(name, env)
        if value := lookup(name):
            hide_value(value)
            passed[name] = value
    return env | passed


def _check_name(name: str, env: Mapping[str, str]) -> None:
    if name in env or is_setting(name):
        raise ScoutRunError(
            f"{name} is a setting, so it can't hold a source's secret. Use another name.",
            code="scout_secret_name",
        )


def _credential(session: Session, names: Sequence[str], env: Mapping[str, str]) -> dict[str, str]:
    """The first of *names* that is set, like DET's own lookup."""
    lookup = session.settings().resolve_secret
    for name in names:
        _check_name(name, env)
        if value := lookup(name):
            hide_value(value)
            return {name: value}
    return {}


@dataclass
class _Keys:
    """What reading each key gave, for one report, and its ``secret_version`` then."""

    until: float
    found: dict[str, tuple[str, str | SecretError | None]] = field(default_factory=dict)


_KEEP_SECONDS = 10 * 60  # as long as a question can be answered
_keys: dict[tuple[Path, str], _Keys] = {}


def keep_keys(session: Session, *, again: bool) -> None:
    """Read each key only once until ``drop_keys``, because the Mac asks the person each time.

    Only to hide them in a report: what goes to a website is always read from the key store.
    *again* goes on with what was kept before a question.
    """
    about = (session.workspace.root, session.source_id)
    if not again or about not in _keys:
        _keys[about] = _Keys(time.monotonic() + _KEEP_SECONDS)


def keep_for_answer(session: Session) -> None:
    """Keep them while a question is open, and no longer if nobody answers it."""
    about = (session.workspace.root, session.source_id)
    if (keys := _keys.get(about)) is None:
        return
    keys.until = time.monotonic() + _KEEP_SECONDS

    def too_late() -> None:
        if _keys.get(about) is keys:
            _keys.pop(about, None)

    timer = threading.Timer(_KEEP_SECONDS, too_late)
    timer.daemon = True
    timer.start()


def drop_keys(session: Session) -> None:
    _keys.pop((session.workspace.root, session.source_id), None)


def _key_to_hide(session: Session, names: Sequence[str], env: Mapping[str, str]) -> dict[str, str]:
    """``_credential``, but from what is kept if there is any and it wasn't changed since."""
    about = (session.workspace.root, session.source_id)
    if (keys := _keys.get(about)) is None:
        return _credential(session, names, env)
    if time.monotonic() > keys.until:  # the person took long to answer
        keys = _keys[about] = _Keys(time.monotonic() + _KEEP_SECONDS)
    for name in names:
        version = secret_version(name, project_root=session.workspace.root)  # before reading
        before, value = keys.found.get(name, (None, None))
        if before != version:
            invalidate_secret(name)
            try:
                value = _credential(session, [name], env).get(name)
            except SecretError as exc:  # the person may have said no: don't ask again
                value = exc
            keys.found[name] = (version, value)
        if isinstance(value, SecretError):
            raise value
        if value:
            return {name: value}
    return {}


def _is_saved(session: Session, name: str, env: Mapping[str, str]) -> bool:
    """Whether *name* has a key, without reading it: the Mac asks the person about each read."""
    _check_name(name, env)
    found = secret_status(name, project_root=session.workspace.root)
    if not found["set"] and (problem := found.get(f"{found['backend']}_error")):
        raise SecretError(problem)
    return found["set"]


async def plan_pull(
    session: Session,
    *,
    interval_start: str,
    interval_end: str,
    pii: PiiMode = "none",
    secrets: Sequence[str] = (),
    options: Mapping[str, Any] | None = None,
    settings_only: bool = False,
    pages: int | None = None,
    new_key: str | None = None,
) -> PullPlan:
    """Work out what a pull would do, for a person to confirm. Scout writes nothing here.

    For a ``look``, *options* replace saved source options (give it the same ones).
    *settings_only* leaves the plugin's file alone: the caller has checked it has no code.
    *pages* makes the pull a sample.
    *new_key* is the name of a key that the person is about to enter. No saved key is read here.

    In a process of its own too, because it loads the source's plugin. That process gets no
    secrets.
    """
    refuse_links(session)  # before the plugin loads
    try:
        interval_start, interval_end = resolve_interval(interval_start, interval_end)
    except ValueError as exc:
        raise ScoutRunError(
            "The dates must be valid, and the end must be after the start.", code="scout_dates"
        ) from exc
    env = await anyio.to_thread.run_sync(run_env, session)
    job = {
        "pipeline": session.source_id,
        "task": "plan",
        "options": _sample_options(pages) if pages else options,
        "settings_only": settings_only,
    }
    found: dict[str, Any] | None = None
    with anyio.move_on_after(_PLAN_SECONDS) as limit:
        async with _worker(
            session, job, env | {"PYTHONDONTWRITEBYTECODE": "1"}, subprocess.DEVNULL
        ) as process:
            async for event in _events(process):
                if "plan" in event:
                    found = event["plan"]
                    break
    if found is None and limit.cancelled_caught:
        raise ScoutRunError(
            f"The source's code didn't load within {_PLAN_SECONDS} seconds.",
            code="scout_plan_timeout",
        )
    if found is None:
        raise _died()
    credentials, needs_key = found.pop("credentials"), found.pop("needs_key")
    if new_key is None:
        credential = None
        for name in credentials:  # the first one, like DET's own lookup
            if await anyio.to_thread.run_sync(_is_saved, session, name, env):
                credential = name
                break
    else:
        _check_name(new_key, env)
        credential = new_key if new_key in credentials else None
    if credentials and needs_key and not credential:
        raise _not_saved(credentials[0])
    for name in secrets:
        if not await anyio.to_thread.run_sync(_is_saved, session, name, env):
            raise _not_saved(name)
    plan = PullPlan(
        interval_start=interval_start,
        interval_end=interval_end,
        pii=pii,
        credential=credential,
        secrets=tuple(secrets),
        pages=pages,
        settings_only=settings_only,
        **found,
    )
    joins, replaces = await anyio.to_thread.run_sync(_sort_out, session, plan)
    overlaps = [
        (old.start, old.end)
        for old in replaces
        if plan.dated and plan.bounded and old.setup == plan.setup
    ]
    return replace(plan, joins=_runs(joins), replaces=_runs(replaces), overlaps=tuple(overlaps))


def _sort_out(session: Session, plan: PullPlan) -> tuple[list[Sample], list[Sample]]:
    assert plan.setup is not None  # noqa: S101 - plan_pull always finds one
    return sort_out(
        session,
        setup=plan.setup,
        start=plan.interval_start,
        end=plan.interval_end,
        # Without an end, even far apart days can overlap.
        dated=plan.dated and plan.bounded,
    )


def _runs(samples: list[Sample]) -> tuple[str, ...]:
    return tuple(sample.run for sample in samples)


def recover_interrupted(session: Session) -> None:
    """Undo a pull that was cut off, unless one is running now."""
    if interrupted(session.workspace):
        with suppress(ScoutRunError), _one_run_at_a_time(session):
            recover(session.workspace)


def _sample_options(pages: int) -> dict[str, Any]:
    return {"max_pages": pages}


async def run_pull(
    session: Session, plan: PullPlan, *, on_step: OnStep | None = None
) -> dict[str, Any]:
    """Pull one interval into the sandbox and build its models (``run_onboard``).

    Refused if the pipeline or plugin code changed since *plan* was made. Returns ``rows``,
    ``pages``, ``tables``, ``schema_drafted``, ``scaffolded``, ``replaced`` (samples) and
    ``receipts``, which are paths in the sandbox lake. Cancelling stops the run and everything
    it started. The caller owns the approval: ``det.scout.confirm`` asks for it.

    A run that fails or is cancelled leaves the earlier samples and tables as they were.
    *on_step* also gets a step 0, ``start``, once the run begins.
    """
    env = await anyio.to_thread.run_sync(run_env, session, plan.secrets)
    job = {
        "pipeline": session.source_id,
        "task": "pull",
        "interval_start": plan.interval_start,
        "interval_end": plan.interval_end,
        "pii": plan.pii,
        "secrets": [name for name in plan.secrets if name in env],
        "options": _sample_options(plan.pages) if plan.pages else None,
        "sample": plan.pages is not None,
        "settings_only": plan.settings_only,
        "config_digest": plan.config_digest,
        "host": plan.host,
        "max_pages": plan.max_pages,
        "setup": plan.setup,
    }
    refuse_links(session)  # the lock file could be a link too
    with _one_run_at_a_time(session) as lock, _sandbox_log(session) as log:
        await anyio.to_thread.run_sync(recover, session.workspace)
        joins: list[Sample] = []
        replaces: list[Sample] = []
        if plan.setup is not None:
            joins, replaces = _sort_out(session, plan)
            if (_runs(joins), _runs(replaces)) != (plan.joins, plan.replaces):
                raise ScoutRunError(
                    "Another sample was pulled while waiting for an answer. Ask again.",
                    code="scout_plan_changed",
                )
            job["earlier"] = [(old.start, old.end, old.run) for old in joins]
        await _tell(on_step, 0, len(ONBOARD_STEPS), "start", "")
        earlier = run_receipts(session)
        with nullcontext() if plan.setup is None else rebuild(session) as work:
            result: dict[str, Any] | None = None
            async with _worker(session, job, env, log, pass_fds=(lock,)) as process:
                async for event in _events(process):
                    if "credential" in event:
                        await _give_credential(session, plan, process, event["credential"], env)
                    if "step" in event:
                        await _tell(on_step, *event["step"])
                    if "result" in event:
                        result = event["result"]
                        break
            if result is None:
                raise _died()
            if work is not None:
                new = Sample(
                    run=result["run"],
                    start=plan.interval_start,
                    end=plan.interval_end,
                    setup=plan.setup,
                    dated=plan.dated,
                    rows=result["rows"],
                    pages=result["pages"],
                    # A source's own code decides itself how much to get.
                    complete=plan.settings_only
                    and result["full_pages"]
                    and 1 < result["pages"] < (plan.pages or 0)
                    and (plan.bounded or not plan.dated),
                )
                work.keep([*joins, new])
            return result | {
                "receipts": sorted(run_receipts(session) - earlier),
                "replaced": replaces,
            }


async def _tell(on_step: OnStep | None, number: int, total: int, name: str, detail: str) -> None:
    if on_step is None:
        return
    try:
        await on_step(number, total, name, detail)
    except Exception as exc:  # noqa: BLE001 - progress must not end a run
        logger.warning("scout progress callback failed", error=repr(exc))


async def look(
    session: Session,
    plan: PullPlan,
    task: Literal["inspect", "preview"],
    *,
    options: Mapping[str, Any] | None = None,
    typed: str | None = None,
) -> dict[str, Any]:
    """Ask the source's API once and describe the answer (``_look``). Saves nothing.

    *typed* is a key to send instead of the saved one, which isn't read then.

    *plan* must be made with the same *options*. The caller has asked whether Scout may
    contact its website, with the key in it.
    """
    env = await anyio.to_thread.run_sync(run_env, session)
    job = {
        "pipeline": session.source_id,
        "task": task,
        "settings_only": True,
        "options": options,
        "interval_start": plan.interval_start,
        "interval_end": plan.interval_end,
        "config_digest": plan.config_digest,
        "host": plan.host,
        "max_pages": plan.max_pages,
    }
    refuse_links(session)
    # A preview puts the page in a temporary file. Deleted here, because the process may be
    # stopped before it can. If this server dies instead, the process deletes it.
    with tempfile.TemporaryDirectory(prefix="det-scout-") as tmp:
        env |= {"PYTHONDONTWRITEBYTECODE": "1", "TMPDIR": tmp}
        job["tmp"] = tmp
        with anyio.move_on_after(_LOOK_SECONDS) as limit:
            async with _worker(session, job, env, subprocess.DEVNULL) as process:
                async for event in _events(process):
                    if "credential" in event:
                        await _give_credential(
                            session, plan, process, event["credential"], env, typed
                        )
                    if "result" in event:
                        return event["result"]
    if limit.cancelled_caught:
        raise ScoutRunError(
            f"{plan.host} didn't answer within {_LOOK_SECONDS} seconds. Try again later.",
            code="scout_no_answer",
        )
    raise _died()


async def read_samples(
    session: Session,
    samples: Sequence[tuple[Sample, bool]],
    *,
    days: Callable[[Sample], str],
    settings_only: bool,
    show: Sequence[str],
    only: Sequence[str],
    limit: int,
) -> dict[str, Any]:
    """What the saved samples hold (``_sample``). Asks no website.

    *samples* are all of them, oldest first, each with whether to give records of it. Several
    reads, and pulls of other sources, can go on at the same time.
    """
    job = {"task": "sample", "show": list(show), "only": list(only), "limit": limit}
    about = [{"days": days(one), "wanted": wanted} for one, wanted in samples]
    return await _read(session, job, [one for one, _ in samples], about, settings_only)


async def read_fields(
    session: Session,
    samples: Sequence[Sample],
    *,
    settings_only: bool,
    texts: Callable[[], Sequence[str]] = tuple,
    request: Mapping[str, str] | None = None,
    names: Sequence[str] = (),
    without_key: bool = False,
) -> dict[str, Any]:
    """The fields in the saved samples (``_fields``), and what their pages look like, without
    values. Asks no website.

    Also the *texts* without any personal value of the samples, and which parts of the *request*
    hold one (``_leaks``). *texts* is only called once the saved key is known and can be hidden:
    a word taken out of the middle of a key would leave the rest of it. Words of *names* stay in
    them.

    Has no fields if the samples were made with other settings, but the texts are still compared
    with them. *without_key*: go on if the saved key can't be read, and say so (``key_unread``).
    """
    # A source's own code may save its answers in another way than one file for each page.
    about = [{"complete": one.complete, "by_page": settings_only} for one in samples]

    def given() -> dict[str, Any]:
        return {"texts": list(texts()), "request": dict(request or {}), "names": list(names)}

    job = {"task": "fields"}
    return await _read(session, job, samples, about, settings_only, given, without_key)


async def learn_keys(session: Session, names: Sequence[str]) -> bool:
    """So that ``scrubbed`` can hide them, without a process that needs one. False if one can't
    be read."""
    env = await anyio.to_thread.run_sync(run_env, session)
    known = True
    for name in names:
        try:
            await anyio.to_thread.run_sync(_key_to_hide, session, [name], env)
        except SecretError:
            known = False
    return known


async def find_leaks(
    session: Session,
    samples: Sequence[Sample],
    *,
    settings_only: bool,
    files: Mapping[str, str],
    explained: Sequence[str],
    request: Sequence[str],
    sampled: bool = True,
    without_key: bool = False,
) -> list[str]:
    """Which *files* hold a personal value of the samples (``_leaks``), other than in what is
    *explained* or what the *request* needs. *sampled*: whether the files describe a sample made
    with the settings there are now."""

    def given() -> dict[str, Any]:
        return {"files": dict(files), "explained": list(explained), "request": list(request)}

    about = [{} for _ in samples]
    job = {"task": "leaks"}
    found = await _read(session, job, samples, about, settings_only, given, without_key)
    if sampled and found["other_settings"] == len(samples):
        raise ScoutRunError(
            "The source's settings changed meanwhile, so no report was written. Ask again.",
            code="scout_plan_changed",
        )
    return found["leaks"]


async def _read(
    session: Session,
    job: dict[str, Any],
    samples: Sequence[Sample],
    about: Sequence[dict[str, Any]],
    settings_only: bool,
    given: Callable[[], Mapping[str, Any]] = dict,
    without_key: bool = False,
) -> dict[str, Any]:
    """*given* goes in by stdin: other programs can see what a process was started with."""
    unread = False
    # A look at a sample is no part of a report whose question is still open.
    read = _credential if job["task"] == "sample" else _key_to_hide

    async def credential(names: Sequence[str]) -> dict[str, str]:
        nonlocal unread
        try:
            return await anyio.to_thread.run_sync(read, session, names, env)
        except SecretError:
            if not without_key:
                raise
            unread = True
            return {}

    refuse_links(session)
    if unfinished(session):
        raise ScoutRunError(
            "A pull of this source is running. Try again when it is done.", code="scout_busy"
        )
    env = await anyio.to_thread.run_sync(run_env, session)
    try:
        folders = [str(raw_folder(session, one)) for one in samples]
    except KeyError as exc:
        raise ScoutRunError(
            "The files of a sample are gone. Start over with scout_reset, then pull again.",
            code="scout_sample_gone",
        ) from exc
    job = job | {
        "pipeline": session.source_id,
        "settings_only": settings_only,
        "samples": [
            {"folder": folder, "setup": one.setup, **more}
            for folder, one, more in zip(folders, samples, about, strict=True)
        ],
    }
    found: dict[str, Any] | None = None
    with anyio.move_on_after(_LOOK_SECONDS) as time_limit:
        async with _worker(
            session, job, env | {"PYTHONDONTWRITEBYTECODE": "1"}, subprocess.DEVNULL
        ) as process:
            async for event in _events(process):
                if "credential" in event:
                    await _send(process, await credential(event["credential"]))
                if "texts" in event:
                    # Not asked for before if the source has its own code.
                    await credential(event["texts"])
                    await _send(process, given())
                if "result" in event:
                    found = event["result"]
                    break
    if found is None and time_limit.cancelled_caught:
        raise ScoutRunError(
            f"The samples couldn't be read within {_LOOK_SECONDS} seconds.",
            code="scout_no_answer",
        )
    if found is None:
        raise _died()
    credentials = found.pop("credentials")
    if not settings_only:  # hidden here instead, because that process ran the source's own code
        await credential(credentials)
    shown = scrubbed(found)
    if unread:
        shown["key_unread"] = True
    # The SQL ran with the names as they were.
    if "sql_works" in found and shown["fields"] != found["fields"]:
        shown["sql_works"] = False
    return shown


def scrubbed(value: Any) -> Any:
    if isinstance(value, str):
        return scrub_secrets(value)
    if isinstance(value, list):
        return [scrubbed(item) for item in value]
    if isinstance(value, dict):
        return {scrub_secrets(key): scrubbed(item) for key, item in value.items()}
    return value


def start_over(session: Session, runs: Sequence[str]) -> Entry:
    """Delete what was pulled for this source. *runs* are the samples the person was told about."""
    what = f"{len(runs)} sample{'' if len(runs) == 1 else 's'}" if runs else "what was left"
    refuse_links(session)
    with _one_run_at_a_time(session):
        recover(session.workspace)
        if [one.run for one in saved(session)] != list(runs):
            raise ScoutRunError(
                "The samples changed while waiting for an answer, so nothing was deleted. Ask "
                "again.",
                code="scout_plan_changed",
            )
        clear(session)
        entry = Journal(session).append(
            "sandbox",
            f"{STARTED_OVER}: deleted {what} and the tables made from the data.",
            by="user",
        )
        cleared(session)  # last, so that a reset that isn't in the journal can be finished
        return entry


async def _give_credential(
    session: Session,
    plan: PullPlan,
    process: Process,
    asked: list[str],
    env: Mapping[str, str],
    typed: str | None = None,
) -> None:
    # Only the confirmed one, even if another it asks for is saved.
    names = [name for name in asked if name == plan.credential]
    if typed is None:
        found = await anyio.to_thread.run_sync(_credential, session, names, env)
    else:
        for name in names:
            _check_name(name, env)
        hide_value(typed)
        found = dict.fromkeys(names, typed)
    await _send(process, found)


async def _send(process: Process, found: Mapping[str, Any]) -> None:
    assert process.stdin is not None  # noqa: S101 - open_process pipes it
    await process.stdin.send(json.dumps(found).encode() + b"\n")


def _died() -> ScoutRunError:
    return ScoutRunError("The run stopped unexpectedly.", code="scout_run_died")


def _not_saved(name: str) -> ScoutRunError:
    return ScoutRunError(f"No key is saved under the name {name}.", code="secret_not_set")


@asynccontextmanager
async def _worker(
    session: Session,
    job: Mapping[str, Any],
    env: Mapping[str, str],
    log: int,
    pass_fds: tuple[int, ...] = (),
) -> AsyncIterator[Process]:
    """The process that loads the source. Stopped, with all it started, on the way out."""
    async with await anyio.open_process(
        # -P: a file in the workspace must not shadow a Python module.
        [sys.executable, "-P", "-m", "det.scout._worker", json.dumps(job)],
        stderr=log,
        cwd=session.workspace.root,
        env=env,
        start_new_session=True,
        pass_fds=pass_fds,  # the lock: if the server dies, held until the run is gone too
    ) as process:
        try:
            yield process
        finally:
            # The whole group: dbt is a process of its own.
            with suppress(ProcessLookupError, PermissionError):
                os.killpg(process.pid, signal.SIGKILL)


@contextmanager
def _sandbox_log(session: Session) -> Iterator[int]:
    """The run's log, opened only once nothing would be written outside the sandbox."""
    refuse_links(session)
    session.workspace.ensure()  # restores edited dbt files
    with _scrubbed_log(session.run_log) as log:
        yield log


@contextmanager
def _scrubbed_log(path: Path) -> Iterator[int]:
    """A file descriptor for the run's output, written to *path* with secrets masked.

    Done here and not in the run, so it also covers a plugin's ``print``, dbt, and whatever
    a crashing run wrote last.
    """
    read_fd, write_fd = os.pipe()

    def copy() -> None:
        with open(read_fd, "rb") as source, open(path, "wb", opener=_private) as log:
            for line in source:
                log.write(scrub_secrets(line.decode(errors="replace")).encode())

    thread = threading.Thread(target=copy, daemon=True)
    thread.start()
    try:
        yield write_fd
    finally:
        os.close(write_fd)
        thread.join(timeout=5)  # the run has been stopped, so this is the last of its output


@contextmanager
def _one_run_at_a_time(session: Session) -> Iterator[int]:
    with session.run_lock.open("a") as fh:
        try:
            fcntl.flock(fh, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as exc:
            raise ScoutRunError(
                "Another pull is still running. Try again when it is done.", code="scout_busy"
            ) from exc
        yield fh.fileno()


async def _events(process: Process) -> AsyncIterator[dict[str, Any]]:
    assert process.stdout is not None  # noqa: S101 - open_process pipes it
    stream = BufferedByteReceiveStream(process.stdout)
    while True:
        try:
            line = await stream.receive_until(b"\n", _MAX_EVENT_BYTES)
        except (anyio.EndOfStream, anyio.IncompleteRead, anyio.DelimiterNotFound):
            return
        event = json.loads(line)
        if "error" in event:
            raise ScoutRunError(event["error"], code=event["code"], details=event["details"])
        yield event


def _private(path: str, flags: int) -> int:
    return os.open(path, flags, 0o600)
