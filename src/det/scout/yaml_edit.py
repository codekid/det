"""Edit values in a project's YAML files without losing the comments around them.

ruamel.yaml keeps comments but reads YAML 1.2, while DET reads files with PyYAML (1.1,
where a bare ``no`` is false). So values are read with PyYAML, edits are applied to both
documents, and the result is rejected unless PyYAML reads it back as intended.
"""

from __future__ import annotations

import io
import re
from collections import Counter
from collections.abc import Iterable
from itertools import pairwise
from typing import Any, Literal

import yaml
from ruamel.yaml import YAML, CommentToken
from ruamel.yaml.comments import CommentedMap, CommentedSeq
from ruamel.yaml.error import CommentMark
from ruamel.yaml.representer import RoundTripRepresenter
from ruamel.yaml.scalarstring import SingleQuotedScalarString
from ruamel.yaml.util import load_yaml_guess_indent

from det.errors import DetError


def join_key(*parts: str) -> str:
    """``bronze.naming.style``; dots inside a part (API field names) are escaped."""
    return ".".join(p.replace("\\", "\\\\").replace(".", "\\.") for p in parts)


def split_key(key: str) -> list[str]:
    parts, chars = [""], iter(key)
    for char in chars:
        if char == "\\":
            parts[-1] += next(chars, "")
        elif char == ".":
            parts.append("")
        else:
            parts[-1] += char
    return parts


def refuse_overlap(keys: Iterable[str]) -> None:
    """``a`` and ``a.b`` in one change could not be undone independently."""
    paths = sorted(split_key(k) for k in keys)
    for first, second in pairwise(paths):
        if second[: len(first)] == first:
            raise ValueError(f"overlapping config paths: {join_key(*first)}, {join_key(*second)}")


class _Representer(RoundTripRepresenter):
    """Writes ``null`` rather than leaving the value blank."""


_Representer.add_representer(
    type(None), lambda rep, _: rep.represent_scalar("tag:yaml.org,2002:null", "null")
)
# PyYAML reads ruamel's ``1e+20`` as text; its own spelling is ``1.0e+20``.
_Representer.add_representer(
    float,
    lambda rep, value: rep.represent_scalar(
        "tag:yaml.org,2002:float", yaml.safe_dump(value).split("\n")[0]
    ),
)


# Everything up to a ``---`` line: ruamel drops comments there, so it is kept as text.
_HEADER = re.compile(r"\A(?:[ \t]*(?:[#%].*)?\n)*---[ \t]*(?:#.*)?\n")
_COMMENT = re.compile(r"(?:^|(?<=\s))#.*", re.MULTILINE)

Created = Literal["missing", "blank"]


class YamlDoc:
    """One YAML mapping being edited."""

    def __init__(self, text: str) -> None:
        self._text = text
        self._plain = yaml.safe_load(text)
        header = _HEADER.match(text)
        self._header = header.group() if header else ""
        if self._plain is None:
            self._plain = {}
            if text.strip() and not header:  # nothing but comments
                self._header = text.rstrip("\n") + "\n"
        if not isinstance(self._plain, dict):
            raise ValueError("not a YAML mapping")
        body = text[len(self._header) :]
        _, sequence, offset = load_yaml_guess_indent(body)
        self._yaml = YAML()
        self._yaml.Representer = _Representer
        self._yaml.preserve_quotes = True
        self._yaml.width = 4096  # never re-wrap long lines
        if sequence:
            self._yaml.indent(mapping=2, sequence=sequence, offset=offset or 0)
        # Wrapped, so the document itself has a parent like every other section.
        self._rich = CommentedMap({"": self._yaml.load(body) or CommentedMap()})
        # Comments inside values that were replaced: the only ones allowed to go.
        self._dropped: Counter[str] = Counter()

    def get(self, key: str) -> tuple[bool, Any]:
        """``(found, value)`` as DET reads it."""
        node: Any = self._plain
        for part in split_key(key):
            if not isinstance(node, dict) or part not in node:
                return False, None
            node = node[part]
        return True, node

    def set(self, key: str, value: Any) -> dict[str, Created]:
        """Set *key*; return the parent sections this had to start, outermost first."""
        self._refuse_shared(key)
        *parents, leaf = split_key(key)
        created: dict[str, Created] = {}
        node = self._plain
        for depth, part in enumerate(parents, start=1):
            if node.get(part) is None:  # absent, or a bare "overrides:"
                created[join_key(*parents[:depth])] = "blank" if part in node else "missing"
                node[part] = {}
                self._put(parents[: depth - 1], part, {})
            node = node[part]
            if not isinstance(node, dict):
                raise ValueError(f"can't set {key}: {part} is not a mapping")
        node[leaf] = value
        self._put(parents, leaf, value)
        return created

    def delete(self, key: str) -> None:
        if not self.get(key)[0]:
            return
        self._refuse_shared(key)
        *parents, leaf = split_key(key)
        node = self._plain
        for part in parents:
            node = node[part]
        del node[leaf]

        holder, name, inline = self._section(parents)
        section = holder[name]
        following = "" if inline else _detach(*_last(section, leaf))
        self._drop(section[leaf])
        names = list(section)
        previous = names[names.index(leaf) - 1] if names[0] != leaf else None
        del section[leaf]
        if not section:
            holder[name] = _inline_if_empty(CommentedMap())
        _attach(*(_last(section, previous) if previous is not None else (holder, name)), following)

    def dump(self) -> str:
        text = self._header + self._render(self._rich[""])
        try:
            intact = repr(yaml.safe_load(text)) == repr(self._plain)  # repr: True is not 1
        except yaml.YAMLError:
            intact = False
        if not intact:
            raise DetError(
                "Scout could not save this change without altering other settings.",
                code="scout_yaml_edit_failed",
            )
        if _comments(self._text) - _comments(text) - self._dropped:
            raise DetError(
                "Scout could not save this change without losing comments in the file.",
                code="scout_yaml_edit_failed",
            )
        return text

    def _render(self, node: Any) -> str:
        out = io.StringIO()
        self._yaml.dump(node, out)
        return out.getvalue()

    def _drop(self, node: Any) -> None:
        if isinstance(node, CommentedMap | CommentedSeq):
            self._dropped += _comments(self._render(CommentedMap({"": node})))

    def _refuse_shared(self, key: str) -> None:
        """An aliased section (``&x`` / ``*x``) is one object: an edit shows up twice."""
        uses: Counter[int] = Counter()

        def count(node: Any) -> None:
            if isinstance(node, dict | list):
                uses[id(node)] += 1
                if uses[id(node)] == 1:
                    for child in node.values() if isinstance(node, dict) else node:
                        count(child)

        count(self._plain)
        node: Any = self._plain
        for part in split_key(key)[:-1]:
            node = node.get(part) if isinstance(node, dict) else None
            if uses[id(node)] > 1:
                raise DetError(
                    f"Can't change {key}: {part} is shared with another section of the file.",
                    code="scout_yaml_shared_section",
                    details={"key": key},
                )

    def _section(self, parents: list[str]) -> tuple[Any, str, bool]:
        """The mapping at *parents*, as (its parent, its key, whether it is inline)."""
        holder, name, inline = self._rich, "", _is_inline(self._rich[""])
        for part in parents:
            holder, name = holder[name], part
            inline = inline or _is_inline(holder[name])
        return holder, name, inline

    def _put(self, parents: list[str], leaf: str, value: Any) -> None:
        holder, name, inline = self._section(parents)
        section = holder[name]
        if leaf in section:
            old = _last(section, leaf)
            following = "" if inline else _detach(*old)
            self._drop(section[leaf])
        else:
            # Comments above the next setting hang off whatever comes last before it.
            following = "" if inline else _detach(*_last(holder, name))
        if not section and not inline:
            section.fa.set_block_style()
        section[_quoted(leaf)] = _rich(value, inline=inline)
        _attach(*_last(section, leaf), following)


def _comments(text: str) -> Counter[str]:
    chars = list(text)
    for token in yaml.scan(text):
        if isinstance(token, yaml.ScalarToken):  # a "#" inside a value is not a comment
            start, end = token.start_mark.index, token.end_mark.index
            chars[start:end] = "_" * (end - start)
    return Counter(c.rstrip() for c in _COMMENT.findall("".join(chars)))


def _quoted(text: str) -> str:
    """Quote text PyYAML would read as something else (``no``, ``on``, ``1_0``)."""
    try:
        same = yaml.safe_load(text) == text
    except yaml.YAMLError:
        same = False
    return text if same else SingleQuotedScalarString(text)


def _rich(value: Any, *, inline: bool = False) -> Any:
    """*value* as ruamel nodes; inside an inline section everything must be inline."""
    if isinstance(value, dict):
        node = CommentedMap(
            (_quoted(k) if isinstance(k, str) else k, _rich(v, inline=inline))
            for k, v in value.items()
        )
    elif isinstance(value, list | tuple):
        node = CommentedSeq(_rich(v, inline=inline) for v in value)
    else:
        return _quoted(value) if isinstance(value, str) else value
    if inline:
        node.fa.set_flow_style()
    return _inline_if_empty(node)


def _inline_if_empty(node: Any) -> Any:
    """``{}`` / ``[]``: an empty block breaks the file when a comment follows its name."""
    if not node:
        node.fa.set_flow_style()
    return node


def _is_inline(node: Any) -> bool:
    """Written as ``{a: b}`` / ``[a, b]``. An empty one can still become a block."""
    return bool(node) and node.fa.flow_style() is True


def _is_block(node: Any) -> bool:
    return isinstance(node, CommentedMap | CommentedSeq) and bool(node) and not _is_inline(node)


def _last(container: Any, key: Any) -> tuple[Any, Any]:
    """Where the text of ``container[key]`` ends: its innermost last item.

    Inline ``[a, b]`` / ``{a: b}`` count as one item: comments come after the bracket.
    """
    while _is_block(container[key]):
        container = container[key]
        key = len(container) - 1 if isinstance(container, CommentedSeq) else list(container)[-1]
    return container, key


def _slot(container: Any) -> int:
    return 0 if isinstance(container, CommentedSeq) else 2


def _detach(container: Any, key: Any) -> str:
    """Take the lines after an item (comments, blanks), leaving its same-line comment."""
    tokens = container.ca.items.get(key)
    token = tokens[_slot(container)] if tokens else None
    if token is None:
        return ""
    same_line, _, following = token.value.partition("\n")
    if same_line:
        token.value = same_line + "\n"
    else:
        tokens[_slot(container)] = None
    return following


def _attach(container: Any, key: Any, following: str) -> None:
    if not following:
        return
    tokens = container.ca.items.setdefault(key, [None, None, None, None])
    token = tokens[_slot(container)]
    if token is None:
        tokens[_slot(container)] = CommentToken("\n" + following, CommentMark(0), None)
    else:
        token.value += following
