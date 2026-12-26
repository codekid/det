"""Change values in a project's YAML files, leaving every other line as it was.

PyYAML reports where each key and value sits in the text, so an edit replaces only that
part: comments, spacing and line endings elsewhere cannot change. Each edit is read back
with PyYAML, which is what DET uses, and refused unless it did exactly what was asked.
"""

from __future__ import annotations

import copy
import re
from collections.abc import Iterable, Iterator, Mapping
from dataclasses import dataclass, field
from itertools import pairwise
from typing import Any, Literal

import yaml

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


def same(a: Any, b: Any) -> bool:
    """Equal with equal types: ``True`` is not ``1``, and the key ``200`` is not ``"200"``."""
    if type(a) is not type(b):
        return False
    if isinstance(a, dict):
        typed = {(type(k), k): v for k, v in b.items()}
        return len(a) == len(b) and all(
            (type(k), k) in typed and same(v, typed[type(k), k]) for k, v in a.items()
        )
    if isinstance(a, list):
        return len(a) == len(b) and all(same(x, y) for x, y in zip(a, b, strict=True))
    return repr(a) == repr(b)


Created = Literal["missing", "blank"]
_COMMA = re.compile(r"[ \t]*,[ \t]*")


@dataclass
class _Node:
    """A YAML value and where its text starts and ends (no trailing comment or newline)."""

    kind: Literal["map", "list", "scalar", "alias"]
    start: int
    end: int
    inline: bool = False  # {a: b} / [a, b]
    anchor: str | None = None  # the name it defines, or refers to for an alias
    pairs: list[tuple[_Node, _Node]] = field(default_factory=list)
    items: list[_Node] = field(default_factory=list)
    name: Any = None  # the decoded text, once a key has been looked at


# Replace text[start:end] with the string.
_Splice = tuple[int, int, str]


class YamlDoc:
    """One YAML mapping being edited."""

    def __init__(self, text: str) -> None:
        self._newline = "\r\n" if "\r\n" in text else "\n"
        self._load(text)

    def get(self, key: str) -> tuple[bool, Any]:
        """``(found, value)`` as DET reads it.

        A value inherited through a merge (``<<: *x``) is not found: the section itself
        doesn't set it.
        """
        node, plain = self._root, self._plain
        for part in split_key(key):
            pair = self._own(node, part)
            if pair is None:
                return False, None
            node, plain = pair[1], plain[self._key(pair[0])]
            if node.kind == "alias":
                node = self._anchors[node.anchor or ""]
        return True, plain

    def set(self, key: str, value: Any) -> dict[str, Created]:
        """Set *key*; return the parent sections this had to start, outermost first."""
        return self.update({key: value})

    def update(self, values: Mapping[str, Any]) -> dict[str, Created]:
        """Set several keys, none inside another; existing ones in a single pass."""
        present = {k: v for k, v in values.items() if self.get(k)[0]}
        expected = copy.deepcopy(self._plain)
        splices: list[_Splice] = []
        for key, value in present.items():
            *parents, leaf = split_key(key)
            path, plain = self._walk(key, parents, expected)
            pair = self._own(path[-1], leaf)
            assert pair is not None  # noqa: S101 - get() found it
            plain[self._key(pair[0])] = value
            splices.append(self._replace(*pair, value, any(n.inline for n in path)))
        splices.sort()
        if any(first[1] > second[0] for first, second in pairwise(splices)):
            for key, value in present.items():
                self.update({key: value})
        elif splices:
            self._accept(splices, expected)
        created: dict[str, Created] = {}
        for key, value in values.items():
            if key not in present:
                created.update(self._add(key, value))
        return created

    def _add(self, key: str, value: Any) -> dict[str, Created]:
        parts = split_key(key)
        expected = copy.deepcopy(self._plain)
        path, plain = self._walk(key, parts[:-1], expected)
        depth = len(path) - 1
        created: dict[str, Created] = {}
        for missing in range(depth, len(parts) - 1):
            created[join_key(*parts[: missing + 1])] = "missing"
        for part in reversed(parts[depth + 1 :]):
            value = {part: value}
        leaf = parts[depth]
        section = path[-1]
        if section.kind == "scalar" and depth:  # a bare "overrides:"
            created = {join_key(*parts[:depth]): "blank", **created}
        plain[leaf] = value
        inline = any(n.inline and n.pairs for n in path)
        if section.pairs:
            splice = self._insert(section, leaf, value, inline)
        elif depth:
            owner = self._own(path[-2], parts[depth - 1])
            assert owner is not None  # noqa: S101 - _walk went through it
            splice = self._replace(*owner, {leaf: value}, inline)
        else:
            splice = self._start_document({leaf: value})
        self._accept([splice], expected)
        return created

    def delete(self, key: str) -> None:
        if not self.get(key)[0]:
            return
        parts = split_key(key)
        expected = copy.deepcopy(self._plain)
        path, plain = self._walk(key, parts[:-1], expected)
        section = path[-1]
        pair = self._own(section, parts[-1])
        assert pair is not None  # noqa: S101 - get() found it
        del plain[self._key(pair[0])]
        inline = any(n.inline for n in path)
        if len(section.pairs) > 1:
            splice = self._remove(section, section.pairs.index(pair))
        elif len(path) > 1:
            owner = self._own(path[-2], parts[-2])
            assert owner is not None  # noqa: S101 - _walk went through it
            splice = self._replace(*owner, {}, inline)
        else:
            splice = section.start, section.end, "{}"
        merges = any(self._key(k) == "<<" for k, _ in section.pairs)
        self._accept([splice], expected, inherited=parts if merges else None)

    def dump(self) -> str:
        return self._text

    # Reading -------------------------------------------------------------------------

    def _load(self, text: str) -> None:
        try:
            plain = yaml.safe_load(text)
            events = list(yaml.parse(text, Loader=yaml.SafeLoader))
        except yaml.YAMLError as exc:
            raise DetError(f"not valid YAML: {exc}", code="scout_yaml_invalid") from exc
        if plain is not None and not isinstance(plain, dict):
            raise ValueError("not a YAML mapping")
        self._text, self._plain = text, plain if plain is not None else {}
        self._indents: tuple[int, int] | None = None
        self._anchors: dict[str, _Node] = {}
        self._aliased: set[str] = set()
        nodes = (e for e in events if isinstance(e, yaml.NodeEvent | yaml.CollectionEndEvent))
        first = next(nodes, None)
        self._root = (
            _Node("scalar", len(text), len(text)) if first is None else self._node(first, nodes)
        )

    def _node(self, event: Any, events: Iterator[Any]) -> _Node:
        start, end = event.start_mark.index, event.end_mark.index
        if isinstance(event, yaml.AliasEvent):
            self._aliased.add(event.anchor)
            return _Node("alias", start, end, anchor=event.anchor)
        if isinstance(event, yaml.ScalarEvent):
            if event.style in ("|", ">"):
                end = start + len(self._text[start:end].rstrip())
            node = _Node("scalar", start, end, anchor=event.anchor)
        else:
            kind = "map" if isinstance(event, yaml.MappingStartEvent) else "list"
            node = _Node(kind, start, end, inline=bool(event.flow_style), anchor=event.anchor)
        if event.anchor:
            self._anchors[event.anchor] = node
        if node.kind == "scalar":
            return node
        children: list[_Node] = []
        for child in events:
            if isinstance(child, yaml.CollectionEndEvent):
                node.end = child.end_mark.index if node.inline else children[-1].end
                break
            children.append(self._node(child, events))
        if node.kind == "map":
            node.pairs = list(zip(children[::2], children[1::2], strict=True))
        else:
            node.items = children
        return node

    def _key(self, node: _Node) -> Any:
        if node.name is None:
            text = self._text[node.start : node.end]
            # "<<" merges another section in, and can't be read outside a mapping.
            keep = text == "<<" or node.kind == "alias"
            node.name = text if keep else yaml.safe_load(text)
        return node.name

    def _own(self, section: _Node, part: str) -> tuple[_Node, _Node] | None:
        """The pair written in *section* for *part*, which may spell a key like ``200``."""
        spelled = None
        for pair in reversed(section.pairs):  # of duplicate keys, the last one counts
            key = self._key(pair[0]) if pair[0].kind == "scalar" else None
            if key == part:
                return pair
            if not isinstance(key, str) and self._text[pair[0].start : pair[0].end] == part:
                spelled = spelled or pair
        return spelled

    def _walk(self, key: str, parents: list[str], plain: dict) -> tuple[list[_Node], dict]:
        """Follow *parents* as far as they exist, in the text and in the values *plain*.

        Returns the sections passed through, and the values of the innermost one.
        """
        path = [self._root]
        for part in parents:
            pair = self._own(path[-1], part)
            if pair is None:
                if part in plain:
                    raise _shared(key, part)  # inherited through a merge
                break
            name, node = self._key(pair[0]), pair[1]
            if node.kind == "alias" or node.anchor in self._aliased:
                raise _shared(key, part)
            if plain[name] is None:
                plain[name] = {}
            if not isinstance(plain[name], dict):
                raise ValueError(f"can't set {key}: {part} is not a mapping")
            path.append(node)
            plain = plain[name]
        return path, plain

    # Writing -------------------------------------------------------------------------

    def _replace(self, key: _Node, old: _Node, value: Any, inline: bool) -> _Splice:
        text = self._text
        colon = text.index(":", key.end) + 1
        new = self._value(value, self._column(key.start), inline)
        end = self._line_end(old.end)
        if not inline and "\n" in text[colon : old.start]:
            # The old value sits on its own lines; keep a comment beside the key.
            beside = text[colon : self._line_end(colon)]
        elif not new.startswith("\n") and old.end > old.start:
            return old.start, old.end, new
        else:
            beside = text[old.end : end]
        if new.startswith("\n"):
            return colon, end, beside + self._lines(new)
        return colon, end, f" {new}{beside}"

    def _insert(self, section: _Node, leaf: str, value: Any, inline: bool) -> _Splice:
        last = section.pairs[-1][1]
        if inline:
            return last.end, last.end, f", {_inline(leaf)}: {self._value(value, 0, True)}"
        column = self._column(section.pairs[0][0].start)
        at = self._line_end(last.end)
        return at, at, self._lines(self._pair(leaf, value, column))

    def _start_document(self, value: dict[str, Any]) -> _Splice:
        """The first setting of a file that is blank, ``{}``, or only comments."""
        lines = "".join(self._pair(k, v, 0) for k, v in value.items())[1:]
        if self._root.kind == "map":
            return self._root.start, self._root.end, self._lines(lines)
        gap = "" if not self._text or self._text.endswith("\n") else "\n"
        return len(self._text), len(self._text), self._lines(gap + lines + "\n")

    def _remove(self, section: _Node, index: int) -> _Splice:
        text, (key, value) = self._text, section.pairs[index]
        line = key.start - self._column(key.start)
        if section.inline:
            previous = section.pairs[index - 1][1].end if index else key.start
            if index == len(section.pairs) - 1 and "#" not in text[previous : key.start]:
                return previous, value.end, ""
            comma = _COMMA.match(text, value.end)
            end = comma.end() if comma else value.end
            rest = text[end : self._line_end(end)].strip()
            if text[line : key.start].strip() or (rest and not rest.startswith("#")):
                return key.start, end, ""
        else:
            end = value.end
        # The setting has its lines to itself: take them whole, with its own comment.
        after = text.find("\n", end) + 1
        if after:
            return line, after, ""
        return self._line_end(line - 1 - text.startswith("\r\n", line - 2)), len(text), ""

    def _pair(self, key: str, value: Any, column: int) -> str:
        new = self._value(value, column, False)
        gap = "" if new.startswith("\n") else " "
        return f"\n{' ' * column}{_inline(key)}:{gap}{new}"

    def _value(self, value: Any, column: int, inline: bool) -> str:
        """*value* as text: on one line, or starting with a newline when it is a block."""
        if inline or not value or not isinstance(value, dict | list):
            return _inline(value)
        step, list_offset = self._style()
        block = yaml.dump(
            value,
            Dumper=_IndentedLists if list_offset else _Dumper,
            sort_keys=False,
            allow_unicode=True,
            default_flow_style=False,
            width=_NO_WRAP,
            indent=step,
        )
        prefix = " " * (column + (step if isinstance(value, dict) else list_offset))
        return "".join(f"\n{prefix}{line}" for line in block.splitlines())

    def _style(self) -> tuple[int, int]:
        """How far this file indents nested sections, and lists under their key."""
        if self._indents:
            return self._indents
        step = list_offset = None
        stack = [self._root]
        while stack:
            node = stack.pop()
            for key, value in node.pairs:
                child = value.pairs[0][0] if value.pairs else value
                offset = self._column(child.start) - self._column(key.start)
                if not node.inline and not value.inline and value.kind == "map":
                    step = step or max(offset, 0)
                elif not node.inline and not value.inline and value.kind == "list":
                    list_offset = offset if list_offset is None else list_offset
                stack.append(value)
        self._indents = step or 2, max(list_offset or 0, 0)
        return self._indents

    def _lines(self, text: str) -> str:
        return text.replace("\n", self._newline)

    def _column(self, index: int) -> int:
        start = self._text.rfind("\n", 0, index) + 1
        if start == 0 and self._text.startswith("\ufeff"):  # a byte order mark takes no room
            start = 1
        return index - start

    def _line_end(self, index: int) -> int:
        """Where the line ends, before its own line break: a file can mix two kinds."""
        end = self._text.find("\n", index)
        if end < 0:
            return len(self._text)
        return end - 1 if end > index and self._text[end - 1] == "\r" else end

    def _accept(
        self, splices: list[_Splice], expected: dict, inherited: list[str] | None = None
    ) -> None:
        """Apply the edits only if DET reads the result as *expected*."""
        text = self._text
        for start, end, new in reversed(splices):  # last first, so positions stay right
            text = text[:start] + new + text[end:]
        try:
            new = yaml.safe_load(text)
            if inherited:  # removing an override brings the merged value back
                was, now = expected, new
                for part in inherited[:-1]:
                    was, now = was[part], now[part]
                if inherited[-1] in now:
                    was[inherited[-1]] = now[inherited[-1]]
            intact = same(new, expected)
        except (yaml.YAMLError, KeyError, TypeError):
            intact = False
        if not intact:
            raise DetError(
                "Scout could not save this change without altering other settings.",
                code="scout_yaml_edit_failed",
            )
        self._load(text)


def _shared(key: str, part: str) -> DetError:
    return DetError(
        f"Can't change {key}: {part} is shared with another section of the file.",
        code="scout_yaml_shared_section",
        details={"key": key},
    )


_NO_WRAP = 1_000_000


class _Dumper(yaml.SafeDumper):
    def ignore_aliases(self, data: Any) -> bool:
        return True


class _IndentedLists(_Dumper):
    def increase_indent(self, flow: bool = False, indentless: bool = False) -> None:
        super().increase_indent(flow, False)


def _represent_str(dumper: yaml.SafeDumper, text: str) -> yaml.ScalarNode:
    # Text with line breaks stays on one line, as "a\nb".
    style = '"' if any(c in text for c in "\n\r\x85\u2028\u2029") else None
    return dumper.represent_scalar("tag:yaml.org,2002:str", text, style=style)


_Dumper.add_representer(str, _represent_str)


def _inline(value: Any) -> str:
    # In a list, so the text is also safe inside {...} and [...].
    text = yaml.dump(
        [value],
        Dumper=_Dumper,
        sort_keys=False,
        allow_unicode=True,
        default_flow_style=True,
        width=_NO_WRAP,
    )
    return text.strip()[1:-1]
