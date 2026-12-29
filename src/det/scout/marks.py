"""What the person said about personal data: ``true`` for a field that is, ``false`` for one
that isn't. Kept apart from Scout's guesses, which every pull makes again.

Names are tidy and dotted, such as ``owner.user_id``, so that they fit whatever ``field_names``
says. A name covers the whole group under it, unless a longer name says otherwise.
"""

from __future__ import annotations

from collections.abc import Iterable, Mapping
from pathlib import Path

import yaml

from det.errors import DetConfigError
from det.runtime.explain import safe_name
from det.runtime.ids import fs_dataset_parts
from det.runtime.naming import to_snake_case

KEY = "marks"
EMPTY = f"# Whether a field is personal data, as the person said (scout_mark).\n{KEY}: {{}}\n"
Marks = dict[tuple[str, ...], bool]


def marks_file(source: str) -> str:
    provider, name = fs_dataset_parts(source)
    return f"configs/personal/{provider}/{name}.yaml"


def load_marks(root: Path, source: str) -> Marks:
    return parse_marks(read_text(root / marks_file(source)))


def read_text(path: Path) -> str:
    """The text with its line endings as they are, as the journal compares it."""
    try:
        return path.read_bytes().decode("utf-8")
    except FileNotFoundError:
        return ""
    except (OSError, UnicodeDecodeError) as exc:
        raise _unreadable() from exc


def parse_marks(text: str) -> Marks:
    """Never leaves out what it can't read: a mark that got lost would show personal data."""
    try:
        data = yaml.safe_load(text)
    except yaml.YAMLError as exc:
        raise _unreadable() from exc
    if data is None:
        return {}
    # Scout writes "marks: {}" for no choices, so with nothing after it something got lost.
    saved = data.get(KEY) if isinstance(data, dict) else None
    if not isinstance(saved, dict) or not all(
        isinstance(name, str) and isinstance(value, bool) for name, value in saved.items()
    ):
        raise _unreadable()
    return from_saved(saved)


def _unreadable() -> DetConfigError:
    return DetConfigError(
        "The file with the person's choices about personal data can't be read. Take back the "
        "last edit made to it by hand.",
        code="scout_marks_file",
    )


def from_saved(saved: Mapping[str, bool]) -> Marks:
    return {tuple(name.split(".")): value for name, value in saved.items()}


def to_saved(marks: Marks) -> dict[str, bool]:
    return {".".join(path): marks[path] for path in sorted(marks)}


def to_names(paths: Iterable[tuple[str, ...]]) -> list[str]:
    return [".".join(path) for path in paths]


def tidy_name(name: str) -> tuple[str, ...]:
    """A field name as the AI gives it, from an answer of Scout or of the API."""
    parts = name.replace("[]", "").split(".")
    path = tuple(to_snake_case(part) for part in parts)
    # It goes into a question, so it must look like the name of a field, also before it is tidied.
    # The tidy one may look like data by chance: userInfoCom.
    if not all(path) or any(safe_name(part) != part for part in parts):
        raise DetConfigError(
            "Give each field's name as scout_preview or scout_sample shows it, such as "
            "owner.user_id.",
            code="scout_field_name",
        )
    return path


def said(marks: Marks, path: tuple[str, ...]) -> bool | None:
    """What the person said about *path*, itself or as part of a group."""
    names = (path[:n] for n in range(len(path), 0, -1))
    return next((marks[name] for name in names if name in marks), None)


def with_choices(marks: Marks, choices: Marks) -> Marks:
    """*marks* after *choices* made together. One about a group replaces older ones inside it."""
    new = marks
    for path in sorted(choices, key=len):  # so that one about a field in it still counts
        new = {name: value for name, value in new.items() if name[: len(path)] != path}
        new[path] = choices[path]
    return new


def loosened(before: Marks, after: Marks) -> list[tuple[str, ...]]:
    """Fields that *after* protects less than *before*."""
    names = sorted({*before, *after})
    # Personal, then no opinion (Scout's guess counts), then not personal.
    rank = {True: 2, None: 1, False: 0}
    return [n for n in names if rank[said(after, n)] < rank[said(before, n)]]
