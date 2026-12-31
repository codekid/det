"""Append-only journal of a session's steps and decisions, and undo.

One JSON object per line. The scouting report is rendered from it, so an entry is never
edited or removed: undo restores the old values and appends an entry that says so.
"""

from __future__ import annotations

import fcntl
import hashlib
import json
import os
import shutil
import tempfile
from collections.abc import Callable, Iterator, Mapping, Sequence
from contextlib import contextmanager, suppress
from dataclasses import asdict, dataclass, field, replace
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, BinaryIO, Literal, get_args

import yaml

from det.errors import DetConflictError, DetError, DetNotFoundError
from det.scout.session import Session, refuse_project_lake
from det.scout.yaml_edit import YamlDoc, refuse_overlap, same

Kind = Literal[
    "purpose",
    "template",
    "connect",
    "sandbox",
    "inspect",
    "request",
    "pagination",
    "record_path",
    "naming",
    "flatten",
    "field_keep",
    "field_drop",
    "pii",
    "type",
    "transform",
    "pull",
    "test",
    "error",
    "fix",
    "revision",
    "report",
]
KINDS: tuple[str, ...] = get_args(Kind)
By = Literal["user", "scout"]
UNDID = "Undid: "


@dataclass(frozen=True)
class FileChange:
    """What one decision changed in one project file.

    ``before`` / ``after`` map config paths (see ``yaml_edit.join_key``) to values. A path
    missing from one of them did not exist on that side, unlike an explicit null.
    ``created`` lists the parent sections the change had to start, and whether each was
    ``missing`` or ``blank`` before.
    """

    file: str
    before: dict[str, Any]
    after: dict[str, Any]
    created: dict[str, str] = field(default_factory=dict)
    # The file before the change, and a hash of it after: while the hash still matches,
    # undo puts the original text back exactly, comments included.
    original: str | None = None
    result: str | None = None


@dataclass(frozen=True)
class Entry:
    """One journal line. ``changes`` covers every file the decision touched."""

    seq: int
    at: str
    kind: str
    summary: str
    reason: str | None = None
    changes: tuple[FileChange, ...] = ()
    by: str = "user"
    approval: str | None = None
    receipts: tuple[str, ...] = ()
    undoes: int | None = None
    replaces: int | None = None  # an entry that failed part-way; this one says what is left


def undoable(entries: Sequence[Entry]) -> Entry | None:
    """The latest change that is still in place."""
    undone = {e.undoes for e in entries} | {e.replaces for e in entries}
    return next(
        (e for e in reversed(entries) if e.changes and e.undoes is None and e.seq not in undone),
        None,
    )


class Journal:
    """The journal of one session. Safe to share between processes."""

    def __init__(self, session: Session) -> None:
        self.session = session
        self.path = session.journal_path

    def entries(self) -> list[Entry]:
        try:
            with self.path.open("rb") as fh:
                fcntl.flock(fh, fcntl.LOCK_SH)  # a change in progress may be taken back
                return self._parse(fh.read())[0]
        except FileNotFoundError:
            return []

    def append(
        self,
        kind: Kind,
        summary: str,
        *,
        reason: str | None = None,
        by: By = "user",
        approval: str | None = None,
        receipts: Sequence[str] = (),
    ) -> Entry:
        """Record a step that changes no config.

        A ``pull`` must name its approval and its run receipts (paths relative to the
        sandbox lake), so the report takes counts and timings from those records. If the
        run wrote no receipt (they can be off, and a failed write is not fatal), *reason*
        must say so.
        """
        if kind == "pull":
            self._check_pull(approval, receipts, reason)
        with self._locked() as (fh, entries):
            return self._write(
                fh,
                entries,
                kind=kind,
                summary=summary,
                reason=reason,
                by=by,
                approval=approval,
                receipts=tuple(receipts),
            )

    def change(
        self,
        kind: Kind,
        summary: str,
        *,
        reason: str,
        files: Mapping[str, Mapping[str, Any]],
        by: By = "user",
        expected: Mapping[str, str] | None = None,
    ) -> Entry:
        """Set values in project YAML files and record them as one decision.

        *files* maps a project-relative file to its config path → value pairs. Either all
        files change or none do. When every value is already set, only the decision is
        recorded and there is nothing to undo. *expected* is the text of files that the values
        were worked out from: if one has changed since, nothing does (``scout_file_changed``).
        """
        if kind == "pull":
            raise ValueError("record a pull with append(), which checks its approval")
        if not reason.strip():
            raise ValueError("a change needs a reason")
        paths = {file: self._project_file(file) for file in files}
        if len(set(paths.values())) != len(paths):
            raise ValueError("the same file is listed twice")
        for values in files.values():
            refuse_overlap(values)
        with self._editing(), self._locked() as (fh, entries):
            changes: list[FileChange] = []
            texts: dict[Path, tuple[str, str]] = {}
            for file, values in files.items():
                original = _read(paths[file])
                if original is None:
                    raise DetNotFoundError(f"{file} does not exist.", code="scout_file_not_found")
                if original != (expected or {}).get(file, original):
                    raise DetConflictError(
                        f"{file} was changed at the same time, so nothing was saved. Try again.",
                        code="scout_file_changed",
                    )
                doc = YamlDoc(original)
                change = _apply(doc, file, values)
                if change.after:
                    text = doc.dump()
                    changes.append(replace(change, original=original, result=_digest(text)))
                    texts[paths[file]] = original, text
            start = fh.seek(0, os.SEEK_END)
            staged = _Staged(texts)
            entry = {"kind": kind, "summary": summary, "reason": reason, "by": by}
            try:
                with staged:
                    # Recorded just before the files are swapped in: undo copes with an
                    # entry whose change never landed, but not with an unrecorded change.
                    recorded = self._write(fh, entries, **entry, changes=tuple(changes))
                    staged.swap()
            except BaseException as exc:
                if not staged.stuck:
                    fh.truncate(start)
                    raise
                # Replace the entry with one for only what is still in place. Listing the
                # other files would let undo revert an edit the user made to them, or stop
                # because of it. The first entry stays: if this write fails, it is the
                # only record of the change.
                left = tuple(c for c in changes if paths[c.file] in staged.stuck)
                with suppress(OSError):
                    written = self._parse(self.path.read_bytes())[0]
                    self._write(fh, written, **entry, changes=left, replaces=written[-1].seq)
                raise DetConflictError(
                    f"Only part of {summary!r} was saved, because a file was edited at the "
                    "same time. Undo it, then try again.",
                    code="scout_change_incomplete",
                    details={"files": [c.file for c in left]},
                ) from exc
            return recorded

    def with_config(self, file: str) -> tuple[str, list[Entry]]:
        """The text of a project file and the entries, both from the same moment."""
        path = self._project_file(file)
        with self._editing():
            return path.read_text(encoding="utf-8"), self.entries()

    def undo(self, *, by: By = "user", seq: int | None = None) -> Entry:
        """Revert the latest change not undone yet; repeat to step further back.

        With *seq*, only if that is the latest change, so a repeated call can't undo two.
        """
        with self._editing(), self._locked() as (fh, entries):
            last = undoable(entries)
            if last is None:
                raise DetNotFoundError("There is nothing to undo.", code="scout_nothing_to_undo")
            if seq is not None and seq != last.seq:
                raise DetConflictError(
                    f"Nothing was undone, because step {seq} isn't the latest change: it was "
                    f"already undone, or something changed after it. The latest is step "
                    f"{last.seq}: {last.summary}.",
                    code="scout_undo_step",
                    details={"seq": last.seq},
                )
            texts: dict[Path, tuple[str, str]] = {}
            for change in last.changes:
                path = self._project_file(change.file)
                current = _read(path)
                if current is None:
                    raise DetConflictError(
                        f"Can't undo {last.summary!r}: {change.file} was deleted or moved "
                        "since then.",
                        code="scout_undo_conflict",
                        details={"file": change.file, "seq": last.seq},
                    )
                if change.original is not None and _digest(current) == change.result:
                    texts[path] = current, change.original
                else:
                    doc = YamlDoc(current)
                    _revert(doc, change, last)
                    texts[path] = current, doc.dump()
            with _Staged(texts) as staged:
                staged.swap()
                return self._write(
                    fh,
                    entries,
                    kind=last.kind,
                    summary=f"{UNDID}{last.summary}",
                    by=by,
                    changes=tuple(FileChange(c.file, c.after, c.before) for c in last.changes),
                    undoes=last.seq,
                )

    def _check_pull(
        self, approval: str | None, receipts: Sequence[str], reason: str | None
    ) -> None:
        if not approval or not (receipts or (reason or "").strip()):
            raise ValueError(
                "a pull entry needs its approval id, and its run receipts or a reason for "
                "having none"
            )
        lake = self.session.lake.resolve()
        for receipt in receipts:
            path = (lake / receipt).resolve()
            if not path.is_relative_to(lake) or not path.is_file():
                raise ValueError(f"run receipt not found in the sandbox lake: {receipt}")

    def _project_file(self, file: str) -> Path:
        root = self.session.workspace.root.resolve()
        path = (root / file).resolve()
        # Either folder may itself be a symlink.
        allowed = any(
            Path(file).parts[:1] == (d,) and path.is_relative_to((root / d).resolve())
            for d in ("configs", "schemas")
        )
        if not allowed or ".." in Path(file).parts or path.suffix not in (".yaml", ".yml"):
            raise ValueError(f"not a config or schema file of this project: {file}")
        refuse_project_lake(self.session.workspace, [path])
        return path

    @contextmanager
    def _editing(self) -> Iterator[None]:
        """Keep other sessions in this workspace from editing project files meanwhile."""
        with self.session.config_lock.open("a") as fh:
            fcntl.flock(fh, fcntl.LOCK_EX)
            yield

    @contextmanager
    def _locked(self) -> Iterator[tuple[BinaryIO, list[Entry]]]:
        """Hold the journal exclusively, positioned to append after its last full line."""
        # Holds copies of config files, so only the user may read it.
        with open(self.path, "a+b", buffering=0, opener=_private) as fh:
            fcntl.flock(fh, fcntl.LOCK_EX)  # released on close
            fh.seek(0)
            entries, size = self._parse(fh.read())
            fh.truncate(size)
            yield fh, entries

    def _parse(self, data: bytes) -> tuple[list[Entry], int]:
        """Entries plus the length of the intact part; a crash can leave half a line."""
        size = data.rfind(b"\n") + 1
        entries = []
        for number, line in enumerate(data[:size].splitlines(), start=1):
            try:
                raw = json.loads(line)
                raw["changes"] = tuple(
                    FileChange(**{**c, **{s: _each(_decode, c[s]) for s in _SIDES}})
                    for c in raw.get("changes") or ()
                )
                raw["receipts"] = tuple(raw.get("receipts") or ())
                entries.append(Entry(**raw))
            except (ValueError, TypeError, KeyError, AttributeError, yaml.YAMLError) as exc:
                raise DetError(
                    f"The session journal is damaged at line {number}: {self.path}",
                    code="scout_journal_damaged",
                    details={"path": str(self.path), "line": number},
                ) from exc
        return entries, size

    def _write(self, fh: BinaryIO, entries: list[Entry], **fields: Any) -> Entry:
        if fields["kind"] not in KINDS:
            raise ValueError(f"unknown journal kind: {fields['kind']!r}")
        if not fields["summary"].strip():
            raise ValueError("a journal entry needs a summary")
        entry = Entry(
            seq=entries[-1].seq + 1 if entries else 1,
            at=datetime.now(UTC).strftime("%Y-%m-%dT%H:%M:%SZ"),
            **fields,
        )
        raw = asdict(entry)
        for change in raw["changes"]:
            change.update({s: _each(_encode, change[s]) for s in _SIDES})
        line = json.dumps(raw, ensure_ascii=False).encode() + b"\n"
        start = fh.seek(0, os.SEEK_END)
        try:
            if fh.write(line) != len(line):
                raise OSError(f"could not write the whole journal entry: {self.path}")
            os.fsync(fh.fileno())
        except OSError:
            fh.truncate(start)
            raise
        return entry


def _apply(doc: YamlDoc, file: str, values: Mapping[str, Any]) -> FileChange:
    change = FileChange(file, {}, {})
    for key, value in values.items():
        found, old = doc.get(key)
        if found and same(old, value):
            continue
        if found:
            change.before[key] = old
        change.after[key] = value
    change.created.update(doc.update(change.after))
    return change


def _revert(doc: YamlDoc, change: FileChange, entry: Entry) -> None:
    before, after = change.before, change.after
    for key in after:
        # Already back to the old value is fine: an earlier undo was interrupted.
        current = doc.get(key)
        if not any(_matches(current, side, key) for side in (after, before)):
            raise DetConflictError(
                f"Can't undo {entry.summary!r}: {key} in {change.file} was changed "
                "outside Scout since then.",
                code="scout_undo_conflict",
                details={"file": change.file, "key": key, "seq": entry.seq},
            )
    left = [key for key in after if not _matches(doc.get(key), before, key)]
    doc.update({key: before[key] for key in left if key in before})
    for key in left:
        if key not in before:
            doc.delete(key)
    for key, was in reversed(change.created.items()):
        if doc.get(key) == (True, {}):
            doc.set(key, None) if was == "blank" else doc.delete(key)


_SIDES = ("before", "after")
_AS_YAML = "$yaml"


def _each(convert: Callable[[Any], Any], values: dict[str, Any]) -> dict[str, Any]:
    return {key: convert(value) for key, value in values.items()}


def _encode(value: Any) -> Any:
    """JSON where that is exact, else YAML text (dates, numeric keys such as ``200:``)."""
    try:
        exact = same(json.loads(json.dumps(value)), value)
    except (TypeError, ValueError):
        exact = False
    if exact and not (isinstance(value, dict) and _AS_YAML in value):
        return value
    return {_AS_YAML: yaml.safe_dump(value, sort_keys=False)}


def _decode(value: Any) -> Any:
    if isinstance(value, dict) and _AS_YAML in value:
        return yaml.safe_load(value[_AS_YAML])
    return value


def _matches(current: tuple[bool, Any], side: Mapping[str, Any], key: str) -> bool:
    found, value = current
    return same(value, side[key]) if found and key in side else found == (key in side)


def _private(path: str, flags: int) -> int:
    return os.open(path, flags, 0o600)


def _read(path: Path) -> str | None:
    """The file's text with its line endings as they are; None when there is no file."""
    try:
        return path.read_bytes().decode("utf-8")
    except FileNotFoundError:
        return None


def _digest(text: str) -> str:
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


class _Staged:
    """New texts for several files, written beside them until ``swap`` puts them in place.

    *texts* maps a file to the text the edit started from and the new one. If the body
    fails, swapped files get their old text back. ``stuck`` lists those that could not,
    because they were edited in between.
    """

    def __init__(self, texts: Mapping[Path, tuple[str, str]]) -> None:
        self.texts = texts
        self.stuck: list[Path] = []
        self._old: dict[Path, Path] = {}
        self._new: dict[Path, Path] = {}
        self._swapped: list[Path] = []

    def __enter__(self) -> _Staged:
        try:
            for path, (old, new) in self.texts.items():
                # The old text too, so that going back needs no disk space.
                self._write(self._old, path, old)
                self._write(self._new, path, new)
        except BaseException:
            self._clean_up()
            raise
        return self

    def swap(self) -> None:
        for path, tmp in self._new.items():
            # The lock only holds off other sessions, not the user's editor. A save between
            # this check and the next line is still lost: no portable call does both.
            if _read(path) != self.texts[path][0]:
                raise DetConflictError(
                    f"{path.name} was edited while Scout was changing it. Try again.",
                    code="scout_file_changed",
                    details={"file": str(path)},
                )
            os.replace(tmp, path)
            self._swapped.append(path)

    def __exit__(self, failed: type[BaseException] | None, *_: object) -> None:
        for path in self._swapped if failed else ():
            try:
                if _read(path) == self.texts[path][1]:
                    os.replace(self._old[path], path)
                    continue
            except (OSError, UnicodeDecodeError):
                pass
            self.stuck.append(path)
        self._clean_up()

    def _write(self, tmps: dict[Path, Path], path: Path, text: str) -> None:
        # A new file only the user can read, never an existing one or a planted symlink.
        fd, name = tempfile.mkstemp(".scout-tmp", f".{path.name}.", path.parent)
        tmps[path] = Path(name)
        with open(fd, "wb") as fh:
            fh.write(text.encode("utf-8"))
            fh.flush()
            os.fsync(fh.fileno())  # or a power cut could leave the renamed file empty
        shutil.copymode(path, name)

    def _clean_up(self) -> None:
        for tmp in (*self._old.values(), *self._new.values()):
            tmp.unlink(missing_ok=True)
