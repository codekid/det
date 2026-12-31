"""What ``_worker`` does so that the report repeats nothing personal from the saved samples.

``hide`` takes values out of what the person or the AI wrote, and ``leaks`` looks through the
finished files. The values stay in that process: only the changed texts and names go back.

Only what the samples hold in fields marked as personal is known here. Another name isn't found.
"""

from __future__ import annotations

import json
import re
import unicodedata
from collections.abc import Collection, Iterable, Iterator, Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any
from urllib.parse import unquote

from det.errors import DetConfigError
from det.runtime.config.pipeline import PipelineConfig
from det.runtime.manifest import read_manifest
from det.scaffold.onboard import records_from_run
from det.scout._look import Path_
from det.scout._sample import _mark, _marked
from det.scout.marks import Marks

HIDDEN = "[hidden]"
Words = tuple[str, ...]
_Value = tuple[str, str]  # the kind of personal data, and the text

# Thai, Japanese and Chinese have no spaces: each character counts as a word.
_UNSPACED = "[\u0e00-\u0e7f\u3040-\u30ff\u3400-\u9fff]"
_WORD = re.compile(rf"{_UNSPACED}|(?:(?!{_UNSPACED})[^\W_]|[\u0300-\u036f])+")
_QUOTE = 5  # words in a row that repeat a part of a longer text
_QUOTE_UNSPACED = 10
_FULL_NAME = 4  # words at most in a name, of which each is looked for too
# With spaces in it, or it could be an address: sales@acme.com, acme.com.
_NAME = re.compile(r"[^\W\d_]+(?:(?:[.,]?\s+|[-'’])[^\W\d_]+)+\.?")
_TIME = re.compile(r"(\d{4}-\d\d-\d\d)[T ]\d")
_NOTHING = {"hidden", "none", "null", "true", "false", "unknown", "the", "and", "for"}
# Names that are everyday words too. Only found with a capital letter.
_EVERYDAY = set(
    "april art august bill chance chase christian dean drew faith frank gene grace grant hope iris "
    "jack joy june lane mark may olive page pat rich rob rose sandy sky sue summer will".split()
)
_SHAPE = re.compile(r"[a9]+")  # as the example records have
_ESCAPED = re.compile(r"\\([^\w\s]|_)")


@dataclass(frozen=True)
class _Word:
    text: str  # as it is compared
    start: int
    end: int
    capital: bool


def _words(text: str) -> list[_Word]:
    return [
        _Word(unicodedata.normalize("NFKC", m[0]).casefold(), *m.span(), m[0][:1].isupper())
        for m in _WORD.finditer(text)
    ]


class _Texts:
    """Some texts, and where each word is in them."""

    def __init__(self, texts: Iterable[str]) -> None:
        self.words = [_words(text) for text in texts]
        self.places: dict[str, list[tuple[int, int]]] = {}
        for number, words in enumerate(self.words):
            for at, word in enumerate(words):
                self.places.setdefault(word.text, []).append((number, at))

    def has_words(self, wanted: Words) -> bool:
        return all(word in self.places for word in wanted)

    def find(self, wanted: Words, *, strict: bool = False) -> Iterator[tuple[int, int, int]]:
        """Which text, and from where to where in it. *strict*: everyday words count too."""
        size = len(wanted)
        only_capital = not strict and size == 1 and wanted[0] in _EVERYDAY
        for number, at in self.places.get(wanted[0], ()):
            found = self.words[number][at : at + size]
            if tuple(word.text for word in found) != wanted:
                continue
            if not only_capital or found[0].capital:
                yield number, found[0].start, found[-1].end


def hide(
    values: Collection[_Value],
    texts: Sequence[str],
    request: Mapping[str, str],
    names: Iterable[str],
) -> dict[str, Any]:
    """*texts* without the *values*, and which parts of the *request* hold one.

    What the request needs stays, also in the texts: the report has to say it anyway. So do the
    *names* of the fields and of the source.
    """
    asked = _Texts(unquote(text) for text in request.values())
    kept: set[int] = set()
    needed: set[Words] = set()
    for wanted in _wanted(values, asked):
        if found := list(asked.find(wanted, strict=True)):
            kept.update(number for number, _, _ in found)
            needed.add(wanted)
    named = _Texts(names)
    written = _Texts(texts)
    spans: list[list[tuple[int, int]]] = [[] for _ in texts]
    for wanted in _wanted(values, written):
        if wanted not in needed and not any(named.find(wanted)):
            for number, start, end in written.find(wanted):
                spans[number].append((start, end))
    return {
        "texts": [_without(text, found) for text, found in zip(texts, spans, strict=True)],
        "kept": [label for number, label in enumerate(request) if number in kept],
    }


def leaks(
    values: Collection[_Value],
    files: Mapping[str, str],
    explained: Iterable[str],
    request: Iterable[str] = (),
) -> list[str]:
    """The *files* that hold one of the *values*, other than in what is *explained* or what the
    *request* needs (``hide``)."""
    texts = _Texts(_ESCAPED.sub(r"\1", text) for text in files.values())
    known, needed = _Texts(explained), _Texts(request)
    found: set[int] = set()
    for wanted in _wanted(values, texts):
        if all(map(_SHAPE.fullmatch, wanted)) or any(known.find(wanted)):
            continue
        if not any(needed.find(wanted, strict=True)):
            found.update(number for number, _, _ in texts.find(wanted))
    return [name for number, name in enumerate(files) if number in found]


def _without(text: str, spans: list[tuple[int, int]]) -> str:
    done, at = "", 0
    for start, end in sorted(spans):
        if start >= at:
            # "Emily Johnson" was one thing, even if it is two values.
            joined = done.endswith(HIDDEN) and at and not text[at:start].strip()
            done += "" if joined else text[at:start] + HIDDEN
        at = max(at, end)
    return done + text[at:]


def _wanted(values: Collection[_Value], texts: _Texts) -> Iterator[Words]:
    """What to look for, of what could be in *texts* at all."""
    seen: set[Words] = set()
    for kind, value in values:
        for wanted in _parts(kind, value, texts):
            if wanted not in seen and texts.has_words(wanted):
                seen.add(wanted)
                yield wanted


def _parts(kind: str, value: str, texts: _Texts) -> Iterator[Words]:
    value = unicodedata.normalize("NFKC", value).strip()
    words = tuple(word.text for word in _words(value))
    if _tells(kind, words):
        yield words
    if day := _TIME.match(value):
        yield tuple(day[1].split("-"))
    if kind in ("direct", "personal") and len(words) <= _FULL_NAME and _NAME.fullmatch(value):
        yield from ((word,) for word in words if _tells("direct", (word,)))
    size = _QUOTE_UNSPACED if any(re.match(_UNSPACED, word) for word in words) else _QUOTE
    # Only those whose words are all there: long texts have very many.
    run = 0
    for at, word in enumerate(words):
        run = run + 1 if word in texts.places else 0
        if run >= size:
            yield words[at - size + 1 : at + 1]


def _tells(kind: str, words: Words) -> bool:
    """Whether a value says something by itself. Many are as short as "ok" or an age."""
    text = "".join(words)
    if not words or text in _NOTHING:
        return False
    if text.isdigit():
        return len(text) >= 5
    if re.match(_UNSPACED, text):
        return len(words) >= (_FULL_NAME if kind == "free_text" else 2)
    if kind == "free_text":  # "Great product" is no one's in particular
        return len(words) >= 3
    return len(text) >= (3 if kind == "direct" else 4)


def _earlier(
    config: PipelineConfig, root: Path, folder: Path, *, plain: bool
) -> list[dict[str, Any]]:
    """The records of a sample whose list may have been in another place of the answer."""
    try:
        if plain:
            # DET saves nothing around the list, so the way to it is the only one there is.
            at: list[str] = []
            for artifact in read_manifest(folder).get("artifacts") or ():
                rows = json.loads((folder / str(artifact.get("path"))).read_text(encoding="utf-8"))
                at = []
                while isinstance(rows, dict) and len(rows) == 1:
                    [(name, rows)] = rows.items()
                    at.append(name)
                break
            options = config.source.overrides | {"record_path": ".".join(at) or None}
            source = config.source.model_copy(update={"overrides": options})
            config = config.model_copy(update={"source": source})
        return records_from_run(config, root, folder)
    except Exception as exc:
        raise DetConfigError(
            "Scout can't read a sample made with earlier settings, so it can't check the report "
            "for what is in it. Delete the samples with scout_reset, then ask for the report "
            "again.",
            code="scout_sample_unreadable",
        ) from exc


def personal(
    config: PipelineConfig, root: Path, *, samples: Sequence[Mapping[str, Any]], marks: Marks
) -> set[_Value]:
    """The values in fields marked as personal. A sample that isn't the ``same`` was made with
    other settings."""
    records = [
        record
        for one in samples
        for record in (
            records_from_run(config, root, Path(one["folder"]))
            if one["same"]
            else _earlier(config, root, Path(one["folder"]), plain=one["plain"])
        )
    ]
    found: dict[Path_, set[str]] = {}

    def look(value: Any, path: Path_) -> None:
        if path:
            found.setdefault(path, set())
        if isinstance(value, dict):
            for name, inner in value.items():
                look(inner, (*path, str(name)))
        elif isinstance(value, list):
            for inner in value:
                look(inner, path)
        elif value is not None and not isinstance(value, bool):
            found[path].add(str(value))

    for record in records:
        look(record, ())
    marked, _ = _marked(config, root, list(found), records, marks)
    kinds = {path: _mark(path, marked) for path in found}
    return {(kind, value) for path, kind in kinds.items() if kind for value in found[path]}
