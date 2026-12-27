"""Run a session's pull in its own process, with only the environment Scout chooses.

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
import sys
import threading
from collections.abc import AsyncIterator, Awaitable, Callable, Iterator, Mapping, Sequence
from contextlib import contextmanager, suppress
from pathlib import Path
from typing import Any

import anyio
import anyio.to_thread
from anyio.abc import Process
from anyio.streams.buffered import BufferedByteReceiveStream

from det.errors import DetError
from det.logging import get_logger, scrub_secrets
from det.scaffold.onboard import PiiMode
from det.scout.sandbox import refuse_links_out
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
_MAX_EVENT_BYTES = 1_000_000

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


async def run_pull(
    session: Session,
    *,
    interval_start: str,
    interval_end: str,
    pii: PiiMode = "none",
    secrets: Sequence[str] = (),
    on_step: OnStep | None = None,
) -> dict[str, Any]:
    """Pull one interval into the sandbox and build its models (``run_onboard``).

    Returns ``rows``, ``schema_drafted`` and ``scaffolded``. Cancelling stops the run and
    everything it started. The caller owns the approval, made with ``sandbox.pull_argv``.
    """
    env = await anyio.to_thread.run_sync(run_env, session, secrets)
    job = {
        "pipeline": session.source_id,
        "interval_start": interval_start,
        "interval_end": interval_end,
        "pii": pii,
        "secrets": [name for name in secrets if name in env],
    }
    refuse_links_out(session)  # the lock file could be a link too
    with _one_run_at_a_time(session) as lock, _sandbox_log(session) as log:
        async with await anyio.open_process(
            # -P: a file in the workspace must not shadow a Python module.
            [sys.executable, "-P", "-m", "det.scout._worker", json.dumps(job)],
            stderr=log,
            cwd=session.workspace.root,
            env=env,
            start_new_session=True,
            pass_fds=(lock,),  # if the server dies, held until the run is gone too
        ) as process:
            try:
                async for event in _events(process):
                    if "credential" in event:
                        found = await anyio.to_thread.run_sync(
                            _credential, session, event["credential"], env
                        )
                        assert process.stdin is not None  # noqa: S101 - open_process pipes it
                        await process.stdin.send(json.dumps(found).encode() + b"\n")
                    if "step" in event and on_step is not None:
                        try:
                            await on_step(*event["step"])
                        except Exception as exc:  # noqa: BLE001 - progress must not end a run
                            logger.warning("scout progress callback failed", error=repr(exc))
                    if "result" in event:
                        return event["result"]
                    if "error" in event:
                        raise ScoutRunError(
                            event["error"], code=event["code"], details=event["details"]
                        )
            finally:
                # The whole group: dbt is a process of its own.
                with suppress(ProcessLookupError, PermissionError):
                    os.killpg(process.pid, signal.SIGKILL)
    raise ScoutRunError("The run stopped unexpectedly.", code="scout_run_died")


@contextmanager
def _sandbox_log(session: Session) -> Iterator[int]:
    """The run's log, opened only once nothing would be written outside the sandbox."""
    refuse_links_out(session)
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
        yield json.loads(line)


def _private(path: str, flags: int) -> int:
    return os.open(path, flags, 0o600)
