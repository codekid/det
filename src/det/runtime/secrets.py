"""
Secret resolution for DET: config carries names, the environment carries values.

One parser serves every store. A payload is either a bare string (the credential
itself) or a JSON object of credential keys. Callers request the keys they need,
so a secret can never smuggle configuration (base_url, host) into a run.
"""

from __future__ import annotations

import hashlib
import json
import os
import re
import subprocess
import sys
import tempfile
import threading
import time
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import Any, Literal
from urllib.parse import parse_qsl, urlsplit

from det.errors import DetConfigError
from det.logging import get_logger, register_secret_value

logger = get_logger(__name__)

SecretsBackend = Literal["env", "file", "keychain"]
_BACKENDS = ("env", "file", "keychain")

DEFAULT_CACHE_TTL_SEC = 300
DEFAULT_SECRETS_FILENAME = ".env.secrets"
# macOS Keychain generic-password service; the secret name is the account.
KEYCHAIN_SERVICE = "det"
_KEYCHAIN_NOT_FOUND = 44
_KEYCHAIN_CANCELLED = 128
# `security -i` cuts its input at about 4,000 characters a line, runs the rest as another command
# and prints it. The value takes two characters for each byte.
KEYCHAIN_MAX_LEN = 1500

# Credential keys a caller may request. Rotation tooling adds host/port/dbname;
# those are ignored so config can never arrive through the secret store.
CREDENTIAL_KEYS: frozenset[str] = frozenset(
    {
        "value",
        "token",
        "api_key",
        "dsn",
        "client_id",
        "client_secret",
        "username",
        "password",
    }
)

# Preference order per caller kind.
HTTP_TOKEN_KEYS = ("token", "api_key", "value")
DSN_KEYS = ("dsn", "value")

_SECRET_NAME_RE = re.compile(r"^[A-Z][A-Z0-9_]*$")
_DOTENV_LINE_RE = re.compile(r"^(?P<name>[A-Za-z_][A-Za-z0-9_]*)=(?P<value>.*)$")
_NON_ALNUM_RE = re.compile(r"[^A-Za-z0-9]+")

# name -> (monotonic read time, payload, "env" | "file")
_CACHE: dict[str, tuple[float, dict[str, str], str]] = {}
_FILE_CACHE: dict[str, tuple[float, dict[str, str]]] = {}
_WARNED_EXTRAS: set[str] = set()
# Two names saved at once would each write the file without the other's.
_FILE_LOCK = threading.Lock()


class SecretError(DetConfigError):
    """Base class for secret resolution failures."""


class SecretNotSetError(SecretError):
    """No configured store supplied a value for the requested name."""

    code = "secret_not_set"


class SecretPayloadError(SecretError):
    """A store supplied a payload DET cannot use."""


def clear_secret_cache() -> None:
    """Drop cached payloads (tests, and after a forced rotation)."""
    _CACHE.clear()
    _FILE_CACHE.clear()
    _WARNED_EXTRAS.clear()


def invalidate_secret(name: str) -> None:
    """Forget one cached payload (module and active settings) so the next read re-fetches it."""
    _CACHE.pop(name, None)
    _FILE_CACHE.clear()
    # settings imports this module while it is still loading.
    from det.runtime.settings import get_active_settings  # noqa: PLC0415

    settings = get_active_settings()
    if settings is not None:
        settings.invalidate_secret(name)


def cache_ttl_sec(env: Mapping[str, str] | None = None) -> int:
    """Seconds a resolved payload stays cached so long backfills see rotations."""
    environ = os.environ if env is None else env
    raw = (environ.get("DET_SECRETS_TTL_SEC") or "").strip()
    if not raw:
        return DEFAULT_CACHE_TTL_SEC
    try:
        value = int(raw)
    except ValueError as exc:
        raise ValueError(
            f"DET_SECRETS_TTL_SEC must be a whole number of seconds, got {raw!r}"
        ) from exc
    if value < 0:
        raise ValueError(f"DET_SECRETS_TTL_SEC must be >= 0, got {value}")
    return value


def resolve_secrets_backend(env: Mapping[str, str] | None = None) -> SecretsBackend:
    """``DET_SECRETS_BACKEND``; defaults to env-only. Fails closed on a typo."""
    environ = os.environ if env is None else env
    raw = (environ.get("DET_SECRETS_BACKEND") or "env").strip().lower()
    if raw not in _BACKENDS:
        raise ValueError(f"DET_SECRETS_BACKEND must be one of {', '.join(_BACKENDS)}, got {raw!r}")
    return raw  # type: ignore[return-value]


def looks_like_secret_name(text: str | None) -> bool:
    """True for an env-style identifier (``DET_POSTGRES_DSN``), not a literal."""
    return bool(_SECRET_NAME_RE.match((text or "").strip()))


def looks_like_uri(text: str | None) -> bool:
    return "://" in (text or "").strip()


def uri_has_userinfo(text: str | None) -> bool:
    """True when a URI embeds user or password (``s3://AKIA:secret@bucket``)."""
    value = (text or "").strip()
    if "://" not in value:
        return False
    try:
        parts = urlsplit(value)
    except ValueError:
        return False
    return bool(parts.username or parts.password)


def looks_like_passwordful_uri(text: str | None) -> bool:
    """True when a URI carries a password in userinfo or a ``password=`` query."""
    value = (text or "").strip()
    if "://" not in value:
        return False
    try:
        parts = urlsplit(value)
    except ValueError:
        return False
    if parts.password:
        return True
    return any(key.lower() == "password" and val for key, val in parse_qsl(parts.query))


def secret_name_candidates(provider: str) -> tuple[str, str]:
    """``example_api`` -> ``DET_EXAMPLE_API`` then ``EXAMPLE_API``."""
    slug = _NON_ALNUM_RE.sub("_", (provider or "").strip()).strip("_").upper()
    if not slug:
        raise ValueError(f"cannot derive a secret name from provider {provider!r}")
    return (f"DET_{slug}", slug)


def source_secret_names(provider: str, auth_env: str | None = None) -> tuple[str, ...]:
    """
    Names to try for a source credential, in order.

    An explicit ``auth_env`` wins (keeps ``EXAMPLE_API_TOKEN`` working); the
    provider-derived names follow so one secret can serve every dataset.
    """
    names: list[str] = []
    explicit = (auth_env or "").strip()
    if explicit:
        names.append(explicit)
    names.extend(secret_name_candidates(provider))
    return tuple(dict.fromkeys(names))


def parse_secret_payload(raw: str, *, name: str = "secret") -> dict[str, str]:
    """
    Normalize a stored payload to a credential mapping.

    A JSON object keeps its allowlisted keys; anything else is a bare credential
    string exposed as ``value``. Unknown keys are ignored with one warning.
    """
    text = (raw or "").strip()
    if not text:
        raise SecretPayloadError(f"{name}: secret is empty")
    if text.startswith("["):
        raise SecretPayloadError(f"{name}: secret must be a string or JSON object")
    if not text.startswith("{"):
        return {"value": text}

    try:
        data = json.loads(text)
    except json.JSONDecodeError as exc:
        raise SecretPayloadError(f"{name}: secret looks like JSON but did not parse") from exc
    if not isinstance(data, dict):
        raise SecretPayloadError(f"{name}: secret must be a string or JSON object")

    payload: dict[str, str] = {}
    extras: list[str] = []
    for key, value in data.items():
        if key in CREDENTIAL_KEYS:
            if value is not None:
                payload[key] = str(value)
        else:
            extras.append(str(key))
    if extras and name not in _WARNED_EXTRAS:
        _WARNED_EXTRAS.add(name)
        logger.warning(
            "secret payload has non-credential keys (ignored)",
            secret_name=name,
            ignored_keys=sorted(extras),
        )
    return payload


def resolve_secret(
    names: str | Sequence[str],
    *,
    keys: Sequence[str],
    env: Mapping[str, str] | None = None,
    project_root: Path | None = None,
    backend: SecretsBackend | None = None,
) -> str:
    """
    First value found for *names*, reading the first present key in *keys*.

    Env always wins; the optional file backend is a fallback. Pass
    ``backend="env"`` to pin process env (MCP inspect never touches a store).
    When a ``DetSettings`` is active (``use_settings``), raw values come from
    ``settings.resolve_secret`` (callable hook) instead of the process cache.
    Raises ``SecretNotSetError`` when nothing supplies the secret: a declared
    credential that cannot be resolved must fail the run, never downgrade
    to an unauthenticated request.
    """
    candidates = [names] if isinstance(names, str) else list(names)
    candidates = [str(n).strip() for n in candidates if str(n or "").strip()]
    if not candidates:
        raise ValueError("resolve_secret requires at least one name")
    if not keys:
        raise ValueError("resolve_secret requires at least one key")

    # settings imports this module while it is still loading.
    from det.runtime.settings import get_active_settings  # noqa: PLC0415

    settings = get_active_settings()
    if settings is not None and backend is None:
        return _resolve_via_settings(candidates, keys=keys, settings=settings)

    chosen = backend or resolve_secrets_backend(env)
    for name in candidates:
        payload = _payload_for(name, backend=chosen, env=env, project_root=project_root)
        if payload is None:
            continue
        for key in keys:
            value = payload.get(key)
            if value is not None and value.strip():
                return value
        raise SecretPayloadError(
            f"{name}: no usable credential key (wanted {', '.join(keys)}; "
            f"found {', '.join(sorted(payload)) or 'none'}). "
            "DET does not assemble a DSN from parts."
        )

    raise SecretNotSetError(
        f"secret is not set: tried {', '.join(candidates)} (DET_SECRETS_BACKEND={chosen})"
    )


def _resolve_via_settings(
    candidates: list[str],
    *,
    keys: Sequence[str],
    settings: Any,
) -> str:
    for name in candidates:
        raw = settings.resolve_secret(name)
        if raw is None or not str(raw).strip():
            continue
        payload = parse_secret_payload(str(raw), name=name)
        for value in payload.values():
            register_secret_value(value)
        for key in keys:
            value = payload.get(key)
            if value is not None and value.strip():
                return value
        raise SecretPayloadError(
            f"{name}: no usable credential key (wanted {', '.join(keys)}; "
            f"found {', '.join(sorted(payload)) or 'none'}). "
            "DET does not assemble a DSN from parts."
        )

    raise SecretNotSetError(
        f"secret is not set: tried {', '.join(candidates)} "
        f"(DET_SECRETS_BACKEND={settings.secrets_backend})"
    )


def _payload_for(
    name: str,
    *,
    backend: SecretsBackend,
    env: Mapping[str, str] | None,
    project_root: Path | None,
) -> dict[str, str] | None:
    ttl = cache_ttl_sec(env)
    now = time.monotonic()
    cached = _CACHE.get(name)
    if cached is not None and now - cached[0] < ttl:
        # A caller pinned to env must not be served a value another store cached.
        if cached[2] in ("env", backend):
            return cached[1]

    environ = os.environ if env is None else env
    raw = environ.get(name)
    source = "env"
    if raw is None or not str(raw).strip():
        if backend == "env":
            return None
        if backend == "keychain":
            raw = read_keychain(name)
        else:
            raw = _read_secrets_file(env=env, project_root=project_root).get(name)
        source = backend
        if raw is None or not str(raw).strip():
            return None

    payload = parse_secret_payload(str(raw), name=name)
    for value in payload.values():
        register_secret_value(value)
    _CACHE[name] = (now, payload, source)
    logger.debug("secret resolved", secret_name=name, backend=source)
    return payload


def secrets_file_path(
    env: Mapping[str, str] | None = None,
    project_root: Path | None = None,
) -> Path:
    """``DET_SECRETS_FILE`` (absolute or project-relative), else ``.env.secrets``."""
    environ = os.environ if env is None else env
    root = (project_root or Path.cwd()).resolve()
    raw = (environ.get("DET_SECRETS_FILE") or "").strip()
    path = Path(raw) if raw else root / DEFAULT_SECRETS_FILENAME
    if not path.is_absolute():
        path = root / path
    return path


def _read_secrets_file(
    *,
    env: Mapping[str, str] | None,
    project_root: Path | None,
) -> dict[str, str]:
    path = secrets_file_path(env=env, project_root=project_root)
    key = str(path)
    ttl = cache_ttl_sec(env)
    now = time.monotonic()
    cached = _FILE_CACHE.get(key)
    if cached is not None and now - cached[0] < ttl:
        return cached[1]

    if not path.is_file():
        raise SecretError(
            f"DET_SECRETS_BACKEND=file but no secrets file at {path}. "
            "Set DET_SECRETS_FILE or create the file (keep it gitignored)."
        )
    if _is_gitignored(path) is False:
        raise SecretError(
            f"refusing to read {path}: it is inside a git repo and not gitignored. "
            "Add it to .gitignore or move it outside the repo."
        )
    mode = path.stat().st_mode
    if mode & 0o077:
        logger.warning(
            "secrets file is group/world readable",
            path=str(path),
            mode=oct(mode & 0o777),
        )

    values = _parse_dotenv(path.read_text(encoding="utf-8"), path=path)
    _FILE_CACHE[key] = (now, values)
    return values


def _is_gitignored(path: Path) -> bool | None:
    """
    True when git ignores the path, False when it does not.

    None when the answer is unknown (no repo, git missing) — the guard only
    protects against committing, which only matters inside a work tree.
    """
    try:
        completed = subprocess.run(  # noqa: S603
            ["git", "check-ignore", "-q", str(path)],  # noqa: S607
            cwd=str(path.parent),
            capture_output=True,
            timeout=5,
            check=False,
        )
    except (OSError, subprocess.SubprocessError):
        return None
    if completed.returncode == 0:
        return True
    if completed.returncode == 1:
        return False
    return None


def _parse_dotenv(text: str, *, path: Path) -> dict[str, str]:
    """
    Strict subset: ``NAME=value``, ``#`` comments, blank lines.

    No ``export``, no multiline, no interpolation — a secrets file that needs
    shell semantics belongs in the environment instead.
    """
    values: dict[str, str] = {}
    for lineno, line in enumerate(text.splitlines(), start=1):
        stripped = line.strip()
        if not stripped or stripped.startswith("#"):
            continue
        if stripped.startswith("export "):
            raise SecretError(f"{path}:{lineno}: 'export' is not supported (use NAME=value)")
        match = _DOTENV_LINE_RE.match(stripped)
        if match is None:
            raise SecretError(f"{path}:{lineno}: expected NAME=value")
        value = match.group("value").strip()
        if len(value) >= 2 and value[0] == value[-1] and value[0] in {"'", '"'}:
            value = value[1:-1]
        values[match.group("name")] = value
    return values


def write_secrets_file(
    name: str,
    value: str,
    *,
    env: Mapping[str, str] | None = None,
    project_root: Path | None = None,
) -> Path:
    """Set *name* in the secrets file (0600), replacing any existing line."""
    if not looks_like_secret_name(name):
        raise ValueError(f"secret name must look like DET_EXAMPLE_API, got {name!r}")
    text = (value or "").strip()
    # The reader splits on every str.splitlines() boundary (\u2028, \x0b, ...), not just \n.
    if not text or len(text.splitlines()) != 1:
        raise SecretPayloadError(f"{name}: secret must be one non-empty line")
    # The reader strips exactly one outer quote pair, so single-quoting round-trips any value.
    return _rewrite_secrets_file(name, f"{name}='{text}'", env=env, project_root=project_root)


def remove_from_secrets_file(
    name: str,
    *,
    env: Mapping[str, str] | None = None,
    project_root: Path | None = None,
) -> Path:
    """Take *name* out of the secrets file. Fine if it isn't there."""
    if not looks_like_secret_name(name):
        raise ValueError(f"secret name must look like DET_EXAMPLE_API, got {name!r}")
    return _rewrite_secrets_file(name, None, env=env, project_root=project_root)


def _rewrite_secrets_file(
    name: str, new_line: str | None, *, env: Mapping[str, str] | None, project_root: Path | None
) -> Path:
    target = secrets_file_path(env=env, project_root=project_root)
    target.parent.mkdir(parents=True, exist_ok=True)
    # Check and write the canonical path: git check-ignore rejects symlinked spellings.
    path = target.resolve()
    if _is_gitignored(path) is False:
        raise SecretError(
            f"refusing to write {path}: it is inside a git repo and not gitignored. "
            "Add it to .gitignore or move it outside the repo."
        )
    with _FILE_LOCK:
        lines = path.read_text(encoding="utf-8").splitlines() if path.is_file() else []
        kept = [line for line in lines if not line.strip().startswith(f"{name}=")]
        body = "".join(f"{line}\n" for line in (*kept, new_line) if line is not None)
        fd, tmp = tempfile.mkstemp(dir=path.parent, prefix=f".{path.name}.", suffix=".tmp")
        try:
            with os.fdopen(fd, "w", encoding="utf-8") as handle:
                handle.write(body)
            os.replace(tmp, path)
        except BaseException:
            Path(tmp).unlink(missing_ok=True)
            raise
    _FILE_CACHE.clear()
    invalidate_secret(name)
    return path


def _security(
    args: list[str], *, capture: bool, timeout: float | None, typed: str | None = None
) -> subprocess.CompletedProcess:
    if sys.platform != "darwin":
        raise SecretError("DET_SECRETS_BACKEND=keychain requires macOS (the `security` tool)")
    try:
        return subprocess.run(  # noqa: S603
            ["security", *args],  # noqa: S607
            capture_output=capture,
            input=typed,
            text=True,
            timeout=timeout,
            check=False,
        )
    except (OSError, subprocess.SubprocessError) as exc:
        raise SecretError(f"keychain: could not run `security`: {exc}") from exc


def read_keychain(name: str) -> str | None:
    """Item value, or None when absent. macOS prompts the user unless an app is trusted."""
    # Long timeout: the read blocks on the user answering the Keychain dialog.
    completed = _security(
        ["find-generic-password", "-s", KEYCHAIN_SERVICE, "-a", name, "-w"],
        capture=True,
        timeout=120,
    )
    if completed.returncode == _KEYCHAIN_NOT_FOUND:
        return None
    if completed.returncode == _KEYCHAIN_CANCELLED:
        raise SecretError(
            f"the Mac's Keychain pop-up for {name} was cancelled or closed. The key is still "
            "saved: try again, and choose Allow in the pop-up"
        )
    if completed.returncode != 0:
        raise SecretError(
            f"keychain read of {name} was denied or failed "
            f"(security exit {completed.returncode}: {completed.stderr.strip()})"
        )
    return completed.stdout.rstrip("\n")


def keychain_has(name: str) -> bool:
    """Whether the item exists. Reads attributes only, so no prompt and no value."""
    return _keychain_attributes(name) is not None


def _keychain_attributes(name: str) -> str | None:
    """What the Keychain says about the item, with its dates but not its value."""
    completed = _security(
        ["find-generic-password", "-s", KEYCHAIN_SERVICE, "-a", name],
        capture=True,
        timeout=10,
    )
    if completed.returncode == _KEYCHAIN_NOT_FOUND:
        return None
    if completed.returncode != 0:
        raise SecretError(
            f"keychain lookup of {name} failed (security exit {completed.returncode})"
        )
    return completed.stdout


def secret_version(name: str, *, project_root: Path | None = None) -> str:
    """Text that changes when *name* is saved again or removed, by any program.

    Reads no value, so macOS doesn't prompt. Another name in the secrets file changes it too.
    """
    if (os.environ.get(name) or "").strip():
        return "env"  # only this process can change it
    backend = resolve_secrets_backend()
    if backend == "keychain":
        found = _keychain_attributes(name)
        return "absent" if found is None else hashlib.sha256(found.encode()).hexdigest()
    if backend == "file":
        try:
            about = secrets_file_path(project_root=project_root).stat()
        except (FileNotFoundError, NotADirectoryError):
            return "absent"
        except OSError as exc:
            raise SecretError(f"could not look at the secrets file: {type(exc).__name__}") from exc
        return f"{about.st_ino}-{about.st_mtime_ns}-{about.st_size}"
    return "absent"


def remove_from_keychain(name: str) -> None:
    """Delete the item, with every "Always Allow" given for it. Fine if there is none."""
    if not looks_like_secret_name(name):
        raise ValueError(f"secret name must look like DET_EXAMPLE_API, got {name!r}")
    _delete_from_keychain(name, "remove")


def _delete_from_keychain(name: str, why: str) -> bool:
    """Whether there was one. *why* is for the error."""
    deleted = _security(
        ["delete-generic-password", "-s", KEYCHAIN_SERVICE, "-a", name],
        capture=True,
        timeout=30,
    )
    if deleted.returncode not in (0, _KEYCHAIN_NOT_FOUND):
        raise SecretError(f"keychain: could not {why} {name} (security exit {deleted.returncode})")
    invalidate_secret(name)
    return deleted.returncode == 0


def store_keychain(name: str, value: str | None = None) -> None:
    """
    Replace the item; `security` itself prompts for the value on the TTY.

    With *value*, for a caller without a TTY, `security` reads it on stdin instead.

    ``-T ""`` trusts no app, so every later read raises a Keychain dialog. The
    value is never in argv (argv is visible in ``ps``). An
    existing item is deleted first rather than updated with ``-U``, so an
    earlier "Always Allow" grant cannot survive the rotation.
    """
    if not looks_like_secret_name(name):
        raise ValueError(f"secret name must look like DET_EXAMPLE_API, got {name!r}")
    if value is not None and not (value.isascii() and value.isprintable() and value.strip()):
        # `security` prints anything else as hex when it is read again.
        raise SecretPayloadError(f"{name}: secret must be one line of plain characters")
    if value is not None and len(value) > KEYCHAIN_MAX_LEN:
        raise SecretPayloadError(f"{name}: secret is longer than {KEYCHAIN_MAX_LEN} characters")
    deleted = _delete_from_keychain(name, "replace")
    if value is None:
        completed = _security(
            ["add-generic-password", "-s", KEYCHAIN_SERVICE, "-a", name, "-T", "", "-w"],
            capture=False,
            timeout=None,
        )
    else:
        # In hex, so that nothing in it can end the line or the argument.
        add = (
            f'add-generic-password -s {KEYCHAIN_SERVICE} -a {name} -T "" -X {value.encode().hex()}'
        )
        completed = _security(["-i"], capture=True, timeout=60, typed=f"{add}\n")
    if completed.returncode != 0:
        removed = ""
        if deleted:
            removed = " (the previous item was already removed; re-run to store it)"
        raise SecretError(
            f"keychain write of {name} failed (security exit {completed.returncode}){removed}"
        )


def secret_status(
    name: str,
    *,
    env: Mapping[str, str] | None = None,
    project_root: Path | None = None,
) -> dict[str, Any]:
    """Which stores hold *name* — booleans only; never returns or prompts for a value."""
    if not looks_like_secret_name(name):
        raise ValueError(f"secret name must look like DET_EXAMPLE_API, got {name!r}")
    environ = os.environ if env is None else env
    backend = resolve_secrets_backend(environ)
    in_env = bool((environ.get(name) or "").strip())

    path = secrets_file_path(env=environ, project_root=project_root)
    in_file: bool | None = None
    file_error: str | None = None
    if path.is_file():
        try:
            values = _read_secrets_file(env=environ, project_root=project_root)
            in_file = bool((values.get(name) or "").strip())
        except SecretError as exc:
            file_error = str(exc)

    in_keychain: bool | None = None
    keychain_error: str | None = None
    if sys.platform == "darwin":
        try:
            in_keychain = keychain_has(name)
        except SecretError as exc:
            keychain_error = str(exc)

    resolvable = (
        in_env
        or (backend == "file" and bool(in_file))
        or (backend == "keychain" and bool(in_keychain))
    )
    unread = [store for store, held in (("keychain", in_keychain), ("file", in_file)) if held]
    hint = None
    if not resolvable and unread:
        hint = (
            f"{name} is stored in {unread[0]}, but DET_SECRETS_BACKEND={backend} does not "
            f"read it. Exporting DET_SECRETS_BACKEND={unread[0]} fixes this name only; "
            "check every secret the pipeline needs before switching."
        )
    return {
        "name": name,
        "backend": backend,
        "set": resolvable,
        # Unknown, not absent: a failed lookup must not be read as "go create it".
        "unknown": not resolvable and (file_error is not None or keychain_error is not None),
        "hint": hint,
        "stores": {"env": in_env, "file": in_file, "keychain": in_keychain},
        "secrets_file": str(path),
        "file_error": file_error,
        "keychain_error": keychain_error,
    }


def suggested_backend() -> str:
    """Store for `det secrets set` guidance: Keychain on macOS, the secrets file elsewhere."""
    return "keychain" if sys.platform == "darwin" else "file"
