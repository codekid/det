"""Record REST responses as masked fixtures and replay them with no network.

``det extract|run|onboard --record DIR`` saves every response ``RestApiSource``
receives under ``DIR/<pipeline>/``; ``--replay DIR`` serves them back, so paginators
run unchanged and no credential is needed. Records (at ``record_path``) are masked
before they are written: schema ``x-det-pii`` paths are redacted and string values
matching a personal-data pattern become ``[redacted:suspected]``. The envelope
(cursors, totals, ``Link``) is kept so pagination replays; the credential is
scrubbed everywhere.
"""

from __future__ import annotations

import json
import re
import shutil
import urllib.parse
from collections import defaultdict, deque
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Literal

import requests
from requests.structures import CaseInsensitiveDict

from det.errors import DetError
from det.runtime.naming import to_snake_case
from det.validation.pii import SUSPECTED, FieldPath, pii_paths, value_pattern

FIXTURE_FORMAT = 1
INDEX = "index.json"
SECRET_MARK = "[redacted:secret]"  # noqa: S105
_BODY_FILE = re.compile(r"^\d{3,}\.json$")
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


_ACTIVE: ContextVar[RestFixtures | None] = ContextVar("det_rest_fixtures", default=None)


def staging_dir(root: Path) -> Path:
    """Where a recording is written until the extract succeeds."""
    return root.with_name(root.name + ".recording")


def _clear(root: Path) -> None:
    for old in root.iterdir():
        if old.name == INDEX or _BODY_FILE.match(old.name):
            old.unlink()


def _commit(root: Path) -> None:
    staging = staging_dir(root)
    if not staging.is_dir():
        return
    root.mkdir(parents=True, exist_ok=True)
    _clear(root)
    for item in staging.iterdir():
        item.replace(root / item.name)
    staging.rmdir()


@contextmanager
def rest_fixtures(fixtures: RestFixtures | None) -> Iterator[None]:
    """Activate *fixtures*; a recording replaces the old one only if the block succeeds."""
    token = _ACTIVE.set(fixtures)
    recording = fixtures.root if fixtures is not None and fixtures.mode == "record" else None
    try:
        yield
    except BaseException:
        if recording is not None:
            shutil.rmtree(staging_dir(recording), ignore_errors=True)
        raise
    else:
        if recording is not None:
            _commit(recording)
    finally:
        _ACTIVE.reset(token)


def active_fixtures() -> RestFixtures | None:
    return _ACTIVE.get()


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
            return f"[redacted:{SUSPECTED}]"
        return value

    return lambda record: walk(record, ())


def _scrub(value: Any, token: str | None) -> Any:
    if not token:
        return value
    if isinstance(value, dict):
        return {_scrub(k, token): _scrub(v, token) for k, v in value.items()}
    if isinstance(value, list):
        return [_scrub(v, token) for v in value]
    if isinstance(value, str):
        return value.replace(token, SECRET_MARK)
    return value


def request_key(method: str, url: str, token: str | None = None) -> str:
    """``METHOD url`` with query pairs sorted and the credential scrubbed."""
    parts = urllib.parse.urlsplit(_scrub(url, token))
    query = urllib.parse.urlencode(sorted(urllib.parse.parse_qsl(parts.query, True)))
    return f"{method.upper()} {urllib.parse.urlunsplit(parts._replace(query=query))}"


def _scan(value: Any) -> Any:
    """Envelope: keep structure (cursors, totals, links) but redact PII-looking strings."""
    if isinstance(value, dict):
        return {k: _scan(v) for k, v in value.items()}
    if isinstance(value, list):
        return [_scan(v) for v in value]
    if isinstance(value, str) and value_pattern(value):
        return f"[redacted:{SUSPECTED}]"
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
        _clear(root)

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


class ReplaySession(requests.Session):
    """Serves recorded responses by request key; never opens a connection."""

    def __init__(self, root: Path) -> None:
        super().__init__()
        index_path = root / INDEX
        try:
            index = json.loads(index_path.read_text(encoding="utf-8"))
        except FileNotFoundError as exc:
            raise FixtureError(
                f"no recorded responses at {root}; record first with --record",
                details={"path": str(root)},
            ) from exc
        except (OSError, ValueError) as exc:
            raise FixtureError(f"unreadable fixture index {index_path}: {exc}") from exc
        if not isinstance(index, dict) or index.get("format") != FIXTURE_FORMAT:
            raise FixtureError(
                f"{index_path} is not fixture format {FIXTURE_FORMAT}; re-record",
                details={"path": str(index_path)},
            )
        self._root = root
        self._queue: dict[str, deque[dict[str, Any]]] = defaultdict(deque)
        for n, entry in enumerate(index.get("responses") or [], start=1):
            self._queue[_check_entry(entry, index_path, n)["request"]].append(entry)

    def send(self, request: Any, **kwargs: Any) -> requests.Response:  # noqa: ARG002
        key = request_key(request.method or "GET", request.url)
        if not self._queue.get(key):
            raise ReplayMissError(
                f"no recorded response for {key}; re-record with --record "
                "(the interval, params, or paginator may have changed)",
                details={"request": key, "path": str(self._root)},
            )
        entry = self._queue[key].popleft()
        response = requests.Response()
        response.status_code = int(entry["status"])
        response.headers = CaseInsensitiveDict(entry.get("headers") or {})
        body = entry.get("body")
        response._content = (self._root / body).read_bytes() if body else b""  # noqa: SLF001
        response.encoding = "utf-8"
        response.url = request.url
        response.request = request
        return response
