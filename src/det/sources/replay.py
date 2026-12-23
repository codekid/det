"""Record REST responses as masked fixtures and replay them with no network.

``det extract|run|onboard --record DIR`` saves every response ``RestApiSource``
receives under ``DIR/<pipeline>/``; ``--replay DIR`` serves them back, so paginators
run unchanged and no credential is needed. Records (at ``record_path``) are masked
before they are written: schema ``x-det-pii`` paths are redacted and string values
matching a personal-data pattern become ``[redacted:suspected]``. The envelope
(cursors, totals, ``Link``) keeps its structure with the same pattern scan; the
credential is scrubbed everywhere.

Layout: each successful recording is a ``gen-*`` folder; ``CURRENT`` names the
live one and is replaced atomically, so a failed or concurrent re-record never
leaves a half-written set behind. Recordings stage in a ``.staging-*`` folder.
"""

from __future__ import annotations

import fcntl
import functools
import json
import os
import re
import shutil
import time
import urllib.parse
import uuid
from collections import defaultdict, deque
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Literal

import requests
from requests.hooks import dispatch_hook
from requests.structures import CaseInsensitiveDict

from det.errors import DetError
from det.runtime.naming import to_snake_case
from det.validation.pii import SUSPECTED, FieldPath, pii_paths, value_pattern

FIXTURE_FORMAT = 1
INDEX = "index.json"
CURRENT = "CURRENT"
SECRET_MARK = "[redacted:secret]"  # noqa: S105
SUSPECTED_MARK = f"[redacted:{SUSPECTED}]"
_BODY_FILE = re.compile(r"^\d{3,}\.json$")
_GENERATION = re.compile(r"^gen-[0-9A-Za-z-]+$")
_LOCK = ".lock"
# Bodies are stored decoded, so transfer/encoding headers would lie on replay.
_DROP_HEADERS = frozenset(
    {
        "authorization",
        "proxy-authorization",
        "cookie",
        "set-cookie",
        "www-authenticate",
        "content-encoding",
        "content-length",
        "transfer-encoding",
        "connection",
        "keep-alive",
        "date",
    }
)

FixtureMode = Literal["record", "replay"]


class ReplayMissError(DetError, LookupError):
    """Replay got a request with no recorded response."""

    code = "replay_miss"


class FixtureError(DetError, ValueError):
    """Fixture directory is missing, unreadable, or from another format."""

    code = "fixture_invalid"


def _identity(record: Any) -> Any:
    return record


@dataclass(frozen=True)
class RestFixtures:
    """Active record/replay target for one extract (set by the runner)."""

    mode: FixtureMode
    root: Path
    mask_record: Callable[[Any], Any] = field(default=_identity)
    # Per-attempt folder a recording writes to until commit_recording.
    staging: Path | None = None


def recording(root: Path, mask_record: Callable[[Any], Any] = _identity) -> RestFixtures:
    return RestFixtures("record", root, mask_record, staging=root / f".staging-{uuid.uuid4().hex}")


_ACTIVE: ContextVar[RestFixtures | None] = ContextVar("det_rest_fixtures", default=None)


@contextmanager
def rest_fixtures(fixtures: RestFixtures | None) -> Iterator[None]:
    token = _ACTIVE.set(fixtures)
    try:
        yield
    finally:
        _ACTIVE.reset(token)


def active_fixtures() -> RestFixtures | None:
    return _ACTIVE.get()


def current_generation(root: Path) -> Path:
    """The live ``gen-*`` folder; refuses names or links that leave *root*."""
    try:
        name = (root / CURRENT).read_text(encoding="utf-8").strip()
    except FileNotFoundError as exc:
        raise FixtureError(
            f"no recorded responses at {root}; record first with --record",
            details={"path": str(root)},
        ) from exc
    except OSError as exc:
        raise FixtureError(f"unreadable {root / CURRENT}: {exc}") from exc
    gen = root / name
    if not _GENERATION.match(name) or gen.is_symlink() or not gen.is_dir():
        raise FixtureError(
            f"{root / CURRENT} names {name!r}, not a fixture generation; re-record",
            details={"path": str(root)},
        )
    return gen


@contextmanager
def _root_lock(root: Path, *, shared: bool) -> Iterator[bool]:
    """flock on ``root/.lock``: commits are exclusive, replay loads are shared.

    Yields whether the lock is held. A reader without write access locks through a
    read-only handle; with no lock file it can open at all, it gets ``False``.
    """
    path = str(root / _LOCK)
    try:
        fd = os.open(path, os.O_CREAT | os.O_RDWR, 0o644)
    except OSError:
        if not shared:
            raise
        try:
            fd = os.open(path, os.O_RDONLY)
        except OSError:
            yield False
            return
    try:
        fcntl.flock(fd, fcntl.LOCK_SH if shared else fcntl.LOCK_EX)
        yield True
    finally:
        fcntl.flock(fd, fcntl.LOCK_UN)
        os.close(fd)


def commit_recording(fixtures: RestFixtures | None) -> None:
    """Publish a finished recording as the live generation (no-op otherwise).

    Keeps the new generation and the one it replaced; older ones are deleted. A
    replay holds the shared lock while it loads, so it never sees a deletion.
    Staging folders are never pruned here: one may belong to a running recording.
    """
    if fixtures is None or fixtures.staging is None or not fixtures.staging.is_dir():
        return
    root = fixtures.root
    stamp = time.strftime("%Y%m%dT%H%M%S", time.gmtime())
    gen = root / f"gen-{stamp}-{uuid.uuid4().hex[:8]}"
    with _root_lock(root, shared=False):
        try:
            previous = current_generation(root)
        except FixtureError:
            previous = None
        fixtures.staging.rename(gen)
        tmp = root / f".{CURRENT}.{uuid.uuid4().hex}"
        tmp.write_text(gen.name + "\n", encoding="utf-8")
        os.replace(tmp, root / CURRENT)
        for old in root.iterdir():
            if _GENERATION.match(old.name) and old not in (gen, previous) and old.is_dir():
                shutil.rmtree(old, ignore_errors=True)


def discard_recording(fixtures: RestFixtures | None) -> None:
    if fixtures is not None and fixtures.staging is not None:
        shutil.rmtree(fixtures.staging, ignore_errors=True)


def record_masker(schema: dict[str, Any], *, snake: bool) -> Callable[[Any], Any]:
    """Mask one wire record: tagged schema paths, then string values that look like PII.

    Only strings are pattern-scanned so numeric ids keep their type on replay.
    """
    paths = pii_paths(schema)
    key_fn = to_snake_case if snake else str

    def walk(value: Any, path: FieldPath) -> Any:
        for i in range(len(path), 0, -1):
            if path[:i] in paths:
                return None if value is None else f"[redacted:{paths[path[:i]]}]"
        if isinstance(value, dict):
            return {k: walk(v, (*path, key_fn(str(k)))) for k, v in value.items()}
        if isinstance(value, list):
            return [walk(v, path) for v in value]
        if isinstance(value, str) and value_pattern(value):
            return SUSPECTED_MARK
        return value

    return lambda record: walk(record, ())


@functools.lru_cache(maxsize=8)
def _token_pattern(token: str) -> re.Pattern[str]:
    """The credential with any mix of raw and percent-encoded characters (any hex case)."""
    chars = []
    for ch in token:
        encoded = "".join(f"%(?i:{b:02x})" for b in ch.encode())
        plus = r"|\+" if ch == " " else ""
        chars.append(f"(?:{re.escape(ch)}|{encoded}{plus})")
    return re.compile("".join(chars))


def _scrub(value: Any, token: str | None) -> Any:
    if not token:
        return value
    if isinstance(value, dict):
        return {_scrub(k, token): _scrub(v, token) for k, v in value.items()}
    if isinstance(value, list):
        return [_scrub(v, token) for v in value]
    if isinstance(value, str):
        return _token_pattern(token).sub(SECRET_MARK, value)
    return value


def _clean(text: str, token: str | None) -> str:
    text = _scrub(text, token)
    return SUSPECTED_MARK if value_pattern(text) else text


def request_key(method: str, url: str, token: str | None = None) -> str:
    """``METHOD url`` with decoded path segments and query values cleaned the same way.

    The credential and PII-looking values are replaced after decoding, so a masked
    cursor replayed from a fixture matches the key recorded from the live request.
    """
    parts = urllib.parse.urlsplit(_scrub(url, token))
    path = "/".join(
        urllib.parse.quote(_clean(urllib.parse.unquote(seg), token), safe="")
        for seg in parts.path.split("/")
    )
    pairs = urllib.parse.parse_qsl(parts.query, keep_blank_values=True)
    query = urllib.parse.urlencode(sorted((_clean(k, token), _clean(v, token)) for k, v in pairs))
    return f"{method.upper()} {urllib.parse.urlunsplit(parts._replace(path=path, query=query))}"


def _scan(value: Any) -> Any:
    """Envelope: keep structure (cursors, totals, links) but redact PII-looking strings."""
    if isinstance(value, dict):
        return {k: _scan(v) for k, v in value.items()}
    if isinstance(value, list):
        return [_scan(v) for v in value]
    if isinstance(value, str) and value_pattern(value):
        return SUSPECTED_MARK
    return value


def _mask_body(body: Any, record_path: str | None, mask_record: Callable[[Any], Any]) -> Any:
    def mask_records(node: Any) -> Any:
        if isinstance(node, list):
            return [mask_record(r) for r in node]
        return mask_record(node)

    if not record_path:
        return mask_records(body)
    keys = record_path.split(".")

    def walk(node: Any, depth: int) -> Any:
        if depth == len(keys):
            return mask_records(node)
        if isinstance(node, dict):
            return {
                k: walk(v, depth + 1) if k == keys[depth] else _scan(v) for k, v in node.items()
            }
        return _scan(node)

    return walk(body, 0)


class RecordingSession:
    """Wraps the live session; saves each response (masked) as it arrives."""

    def __init__(
        self,
        inner: Any,
        root: Path,
        *,
        token: str | None,
        record_path: str | None,
        mask_record: Callable[[Any], Any],
    ) -> None:
        self._inner = inner
        self._root = root
        self._token = token
        self._record_path = record_path
        self._mask_record = mask_record
        self._entries: list[dict[str, Any]] = []
        root.mkdir(parents=True, exist_ok=True)

    def __getattr__(self, name: str) -> Any:
        return getattr(self._inner, name)

    def send(self, request: Any, **kwargs: Any) -> Any:
        response = self._inner.send(request, **kwargs)
        self._save(request, response)
        return response

    def _save(self, request: Any, response: Any) -> None:
        n = len(self._entries) + 1
        entry: dict[str, Any] = {
            "request": request_key(request.method or "GET", request.url, self._token),
            "status": response.status_code,
            "headers": {
                k: _scan(_scrub(v, self._token))
                for k, v in response.headers.items()
                if k.lower() not in _DROP_HEADERS
            },
            "body": None,
        }
        content = response.content or b""
        if content:
            try:
                body = json.loads(content)
            except ValueError:
                # Cannot be masked, so it is not kept.
                entry["body_dropped"] = "not JSON"
            else:
                name = f"{n:03d}.json"
                masked = _mask_body(_scrub(body, self._token), self._record_path, self._mask_record)
                (self._root / name).write_text(json.dumps(masked, indent=2) + "\n")
                entry["body"] = name
        self._entries.append(entry)
        index = {"format": FIXTURE_FORMAT, "responses": self._entries}
        (self._root / INDEX).write_text(json.dumps(index, indent=2) + "\n")


def _check_entry(entry: Any, index_path: Path, n: int) -> dict[str, Any]:
    """Shape-check one index entry; fixtures may come from someone else."""

    def bad(why: str) -> FixtureError:
        return FixtureError(
            f"{index_path} response {n}: {why}; re-record",
            details={"path": str(index_path), "response": n},
        )

    if not isinstance(entry, dict) or not isinstance(entry.get("request"), str):
        raise bad("missing request")
    status = entry.get("status")
    if isinstance(status, bool) or not isinstance(status, int):
        raise bad("status must be an integer")
    if not isinstance(entry.get("headers", {}), dict):
        raise bad("headers must be an object")
    body = entry.get("body")
    # Only NNN.json beside index.json: never a path that escapes the fixture folder.
    if body is not None and (not isinstance(body, str) or not _BODY_FILE.match(body)):
        raise bad(f"body must be a NNN.json file name, got {body!r}")
    return entry


def _read_inside(gen: Path, name: str) -> bytes:
    """Read a fixture file, refusing links (they could point outside the fixtures)."""
    path = gen / name
    if path.is_symlink() or path.resolve().parent != gen.resolve():
        raise FixtureError(
            f"{path} is a link or leaves the fixture folder; re-record",
            details={"path": str(path)},
        )
    try:
        return path.read_bytes()
    except FileNotFoundError:
        raise
    except OSError as exc:
        raise FixtureError(f"unreadable fixture file {path}: {exc}") from exc


class ReplaySession(requests.Session):
    """Serves recorded responses by request key; never opens a connection.

    The live generation is read in full up front, so a concurrent re-record
    cannot swap pages under a replay in progress.
    """

    def __init__(self, root: Path) -> None:
        super().__init__()
        self._queue: dict[str, deque[tuple[dict[str, Any], bytes]]] = defaultdict(deque)
        with _root_lock(root, shared=True) as locked:
            for attempt in range(3):
                try:
                    self._root = self._load(current_generation(root))
                    break
                except (FileNotFoundError, FixtureError) as exc:
                    # Unlocked readers can race a commit's prune (CURRENT then names a
                    # deleted generation, or a file vanishes); reload from CURRENT.
                    if locked or attempt == 2:
                        if isinstance(exc, FixtureError):
                            raise
                        raise FixtureError(f"fixture file missing: {exc.filename}") from exc
                    self._queue.clear()

    def _load(self, gen: Path) -> Path:
        index_path = gen / INDEX
        try:
            index = json.loads(_read_inside(gen, INDEX))
        except ValueError as exc:
            raise FixtureError(f"unreadable fixture index {index_path}: {exc}") from exc
        if not isinstance(index, dict) or index.get("format") != FIXTURE_FORMAT:
            raise FixtureError(
                f"{index_path} is not fixture format {FIXTURE_FORMAT}; re-record",
                details={"path": str(index_path)},
            )
        for n, entry in enumerate(index.get("responses") or [], start=1):
            _check_entry(entry, index_path, n)
            body = entry.get("body")
            content = _read_inside(gen, body) if body else b""
            self._queue[entry["request"]].append((entry, content))
        return gen

    def send(self, request: Any, **kwargs: Any) -> requests.Response:
        key = request_key(request.method or "GET", request.url)
        if not self._queue.get(key):
            raise ReplayMissError(
                f"no recorded response for {key}; re-record with --record "
                "(the interval, params, or paginator may have changed)",
                details={"request": key, "path": str(self._root)},
            )
        entry, content = self._queue[key].popleft()
        response = requests.Response()
        response.status_code = int(entry["status"])
        response.headers = CaseInsensitiveDict(entry.get("headers") or {})
        response._content = content  # noqa: SLF001
        response.encoding = "utf-8"
        response.url = request.url
        response.request = request
        # Same as a live send: dlt's HTTP-error handler is a response hook.
        return dispatch_hook("response", request.hooks, response, **kwargs)
