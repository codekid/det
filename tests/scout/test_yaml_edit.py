"""Editing YAML keeps comments, and DET reads back exactly what was set."""

from __future__ import annotations

from pathlib import Path

import pytest
import yaml

from det.errors import DetError
from det.scout.yaml_edit import YamlDoc, join_key, split_key

ROOT = Path(__file__).resolve().parents[2]
TEXT = """\
# Owned by the data team
name: acme.widgets  # do not rename

source:
  type: acme.widgets
  overrides:
    keys:
    - a
    # why b
    - b  # needed
# Bump on wire breaks only
wire_version: 1
dbt:
  # none yet
  stg: {}  # optional
# the end
"""


def _undo(doc: YamlDoc, key: str, old: tuple[bool, object], created: dict) -> None:
    if old[0]:
        doc.set(key, old[1])
    else:
        doc.delete(key)
    for section in reversed(created):
        doc.delete(section)


@pytest.mark.parametrize(
    ("key", "value"),
    [
        ("wire_version", 2),
        ("name", "acme.other"),
        ("source.type", None),
        ("source.overrides.max_pages", 3),
        ("source.overrides.params", {"state": "no", "n": ["1", 1]}),
        ("dbt.stg.rename", {"a": "b"}),
        ("bronze.naming.style", "identity"),
        ("source.extra", [1, [2]]),
    ],
)
def test_set_then_undo_restores_the_exact_text(key: str, value: object) -> None:
    doc = YamlDoc(TEXT)
    old = doc.get(key)
    created = doc.set(key, value)
    changed = doc.dump()
    assert changed != TEXT and YamlDoc(changed).get(key) == (True, value)
    for line in TEXT.splitlines():
        if "#" in line:
            assert line[line.index("#") :] in changed
    # The note about wire_version stays right above it.
    assert "# Bump on wire breaks only\nwire_version:" in changed

    reopened = YamlDoc(changed)
    _undo(reopened, key, old, created)
    assert reopened.dump() == TEXT


def test_comment_after_an_inline_list() -> None:
    text = "a:\n  b: [x, y]\n# about c\nc: 1\n"
    doc = YamlDoc(text)
    doc.set("a.new", [])
    assert doc.dump() == "a:\n  b: [x, y]\n  new: []\n# about c\nc: 1\n"
    doc.delete("a.new")
    assert doc.dump() == text


def test_refuses_to_save_what_det_would_read_differently(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr("det.scout.yaml_edit._inline", str)
    doc = YamlDoc("a: 1\n")
    with pytest.raises(DetError) as err:
        doc.set("a", "no")
    assert err.value.code == "scout_yaml_edit_failed"
    assert doc.dump() == "a: 1\n"


@pytest.mark.parametrize("value", [["z"], [], "one", {"a": {"b": 1}}, None])
def test_replacing_a_list_keeps_the_next_settings_comment(value: object) -> None:
    doc = YamlDoc(TEXT)
    doc.set("source.overrides.keys", value)
    text = doc.dump()
    assert "# Bump on wire breaks only\nwire_version: 1" in text
    assert "needed" not in text  # belonged to an item that is gone
    assert yaml.safe_load(text)["source"]["overrides"]["keys"] == value


@pytest.mark.parametrize(
    "value",
    ["no", "on", "Yes", "~", "null", "", "1", "1_000", "1:30", "2026-12-25", "a: b", "a #b"]
    + ["- x", "line\nbreak", "é", "'", '"', "=", "0o7", "%", "@x", " pad "],
)
def test_text_stays_text(value: str) -> None:
    doc = YamlDoc("a: 1\n")
    doc.set("a", value)
    doc.set(join_key("m", value), [value])
    assert yaml.safe_load(doc.dump()) == {"a": value, "m": {value: [value]}}


@pytest.mark.parametrize("value", [True, False, 0, 1, -1.5, 1e20, None])
def test_other_scalars_keep_their_type(value: object) -> None:
    doc = YamlDoc("a: x\n")
    doc.set("a", value)
    assert repr(yaml.safe_load(doc.dump())) == repr({"a": value})


def test_yaml_1_1_values_are_read_the_way_det_reads_them() -> None:
    doc = YamlDoc("a: yes\nb: 1\n")
    assert doc.get("a") == (True, True)
    doc.set("b", 2)
    assert doc.dump() == "a: yes\nb: 2\n"


def test_empty_file() -> None:
    doc = YamlDoc("")
    doc.set("a.b", 1)
    assert yaml.safe_load(doc.dump()) == {"a": {"b": 1}}


@pytest.mark.parametrize(
    "path",
    sorted([*ROOT.glob("configs/pipelines/**/*.yaml"), *ROOT.glob("schemas/**/*.yaml")]),
    ids=lambda p: p.name,
)
def test_edits_to_real_files_keep_every_comment(path: Path) -> None:
    text = path.read_text(encoding="utf-8")
    before = yaml.safe_load(text)
    doc = YamlDoc(text)
    created = doc.set("scout_test.a.b", "x")
    for key in list(before):
        doc.set(join_key(key), before[key])  # replaces whole sections with equal ones
    doc.delete("scout_test.a.b")
    for section in reversed(created):
        doc.delete(section)
    assert yaml.safe_load(doc.dump()) == before

    doc = YamlDoc(text)
    doc.set("scout_test.a.b", "x")
    changed = doc.dump()
    comments = [ln.strip() for ln in text.splitlines() if ln.strip().startswith("#")]
    assert [ln.strip() for ln in changed.splitlines() if ln.strip().startswith("#")] == comments


def test_keys_round_trip() -> None:
    for parts in (["a"], ["a", "b.c"], ["a\\", ".b", "\\.c"], ["+1", ""]):
        assert split_key(join_key(*parts)) == parts


@pytest.mark.parametrize(
    "text",
    [
        "# header\n---\na: 1  # one\nb: 2\n",
        "%YAML 1.1\n# header\n---\na: 1\n",
        "a: {b: 1, c: 2}  # n\n# d\nd: 1\n",
        "a:\n  # x: commented out\nc: 1\n",
    ],
    ids=["header", "directive", "inline_section", "blank_section"],
)
@pytest.mark.parametrize("value", [3, {"k": [1]}, []])
def test_unusual_layouts_keep_comments(text: str, value: object) -> None:
    before = yaml.safe_load(text)
    section = isinstance(before["a"], dict) or before["a"] is None
    key = "a.z" if section else "new"
    doc = YamlDoc(text)
    created = doc.set(key, value)
    changed = doc.dump()
    for line in text.splitlines():
        if "#" in line:
            assert line[line.index("#") :] in changed
    if "# d" in text:
        assert "\n# d\nd: 1\n" in changed
    doc = YamlDoc(changed)
    doc.delete(key)
    for name, was in created.items():
        assert (name, was) == ("a", "blank")
        doc.set(name, None)
    assert yaml.safe_load(doc.dump()) == before


def test_file_with_only_comments() -> None:
    doc = YamlDoc("# just a comment")
    doc.set("a", 1)
    assert doc.dump() == "# just a comment\na: 1\n"


@pytest.mark.parametrize("key", ["x.p", "y.p", "y.q.r"])
def test_refuses_shared_sections(key: str) -> None:
    doc = YamlDoc("x: &x\n  p: 1\n  q: {r: 1}\ny: *x\n")
    with pytest.raises(DetError) as err:
        doc.set(key, 2)
    assert err.value.code == "scout_yaml_shared_section"


def test_new_sections_are_written_as_blocks() -> None:
    doc = YamlDoc("a: 1\n")
    doc.set("b.c.d", {"e": [1]})
    assert doc.dump() == "a: 1\nb:\n  c:\n    d:\n      e:\n      - 1\n"


def test_hash_inside_a_value_is_not_a_comment() -> None:
    doc = YamlDoc('a: "x # y"\nb: |\n  # text\n')
    doc.set("a", 1)
    doc.set("b", 2)
    assert doc.dump() == "a: 1\nb: 2\n"


@pytest.mark.parametrize(
    ("text", "key", "value", "expected"),
    [
        ("l:\n  # first\n  - x\nb: 1\n", "l", ["z"], "l:\n  - z\nb: 1\n"),
        ("a:\n    b: 1\n    # hi\n    c: 2\n", "a.b", 5, "a:\n    b: 5\n    # hi\n    c: 2\n"),
        ("a:\n    b: 1\n", "a.c.d", 5, "a:\n    b: 1\n    c:\n        d: 5\n"),
        ("a: [\n  x, # c\n  y,\n]\nb: 1\n", "b", 2, "a: [\n  x, # c\n  y,\n]\nb: 2\n"),
        ("q: 1\nq: 2\nb: { x: 1 }\n", "q", 3, "q: 1\nq: 3\nb: { x: 1 }\n"),
        ("a:\n  200: x\n", "a.200", "y", "a:\n  200: y\n"),
        ("a: 1\r\nb: 2 # c\r\n", "n.m", [1], "a: 1\r\nb: 2 # c\r\nn:\r\n  m:\r\n  - 1\r\n"),
        ("a: 1", "b", 2, "a: 1\nb: 2"),
        ("a: { b: 1 }  # n\n", "a.c", [1], "a: { b: 1, c: [1] }  # n\n"),
        ("a:   1   # n\n", "a", 2, "a:   2   # n\n"),
        ("a: 1  # n\nb: 2\n", "a", [1], "a:  # n\n- 1\nb: 2\n"),
        ("a:  # n\n  - 1  # one\nb: 2\n", "a", 1, "a: 1  # n\nb: 2\n"),
        ("a: |\n  x\n  y\n\n# n\nb: 2\n", "a", 1, "a: 1\n\n# n\nb: 2\n"),
        ("x: &x 1\ny: *x  # n\nz: 1\n", "y", 2, "x: &x 1\ny: 2  # n\nz: 1\n"),
        ('"a b": 1\n', "a b", 2, '"a b": 2\n'),
        ("{}\n", "a", 1, "a: 1\n"),
        ("a: 1\n...\n", "b", 1, "a: 1\nb: 1\n...\n"),
    ],
)
def test_only_the_edited_part_changes(text: str, key: str, value: object, expected: str) -> None:
    doc = YamlDoc(text)
    doc.set(key, value)
    assert doc.dump() == expected


def test_lists_follow_the_files_indentation() -> None:
    doc = YamlDoc("a:\n  l:\n    - x\n")
    doc.set("a.m", ["y", {"k": ["z"]}])
    assert doc.dump() == "a:\n  l:\n    - x\n  m:\n    - y\n    - k:\n        - z\n"


def test_override_of_a_merged_value() -> None:
    text = "x: &x\n  b: 1\n  s: {t: 1}\na:\n  <<: *x\n  c: 1\n"
    doc = YamlDoc(text)
    assert doc.get("a.b") == (False, None)
    doc.set("a.b", 2)
    assert yaml.safe_load(doc.dump())["a"] == {"b": 2, "s": {"t": 1}, "c": 1}
    doc.delete("a.b")
    assert doc.dump() == text
    with pytest.raises(DetError, match="shared"):
        doc.set("a.s.t", 2)


def test_invalid_yaml_has_a_code() -> None:
    with pytest.raises(DetError) as err:
        YamlDoc("a: [1\n")
    assert err.value.code == "scout_yaml_invalid"


@pytest.mark.parametrize(
    ("text", "key", "expected"),
    [
        ("a: 1\r\nb: 2\n# note\r\nc: 3\r\n", "b", "a: 1\r\n# note\r\nc: 3\r\n"),
        ("a: 1\nb: 2\r\nc: 3\n", "b", "a: 1\nc: 3\n"),
        ("a: 1\r\nb: 2", "b", "a: 1"),
        ("a: {\n  b: 1, # one\n  c: 2 # two\n}\n", "a.c", "a: {\n  b: 1, # one\n}\n"),
        ("a: {\n  b: 1, # one\n  c: 2 # two\n}\n", "a.b", "a: {\n  c: 2 # two\n}\n"),
        (
            "a: {\n  b: 1, # one\n  c: 2, # two\n  # on d\n  d: 3\n}\n",
            "a.c",
            "a: {\n  b: 1, # one\n  # on d\n  d: 3\n}\n",
        ),
        ("a: {b: 1, c: 2, d: 3} # n\n", "a.c", "a: {b: 1, d: 3} # n\n"),
        ("a: {b: 1, c: 2} # n\n", "a.b", "a: {c: 2} # n\n"),
        ("a: {b: 1, c: 2} # n\n", "a.c", "a: {b: 1} # n\n"),
        ("a: {b: 1, # one\n  c: 2}\n", "a.c", "a: {b: 1, # one\n  }\n"),
    ],
)
def test_delete_takes_only_the_setting(text: str, key: str, expected: str) -> None:
    doc = YamlDoc(text)
    doc.delete(key)
    assert doc.dump() == expected


def test_edits_in_a_file_with_mixed_line_endings() -> None:
    doc = YamlDoc("a: 1\r\nb: 2\n# keep me\nc: 3\r\n")
    doc.set("b", [1])
    assert doc.dump() == "a: 1\r\nb:\r\n- 1\n# keep me\nc: 3\r\n"


def test_update_sets_many_keys_at_once() -> None:
    doc = YamlDoc("a: {x: 1, y: 2}  # n\nb:\n  - 1\nc: 3\nd: {e: , f: }\n")
    created = doc.update({"c": [4], "a.y": "z", "a.x": 9, "b": 1, "n.m": 5, "d.e": 1, "d.f": 2})
    assert created == {"n": "missing"}
    assert yaml.safe_load(doc.dump()) == {
        "a": {"x": 9, "y": "z"},
        "b": 1,
        "c": [4],
        "d": {"e": 1, "f": 2},
        "n": {"m": 5},
    }
    assert doc.dump().startswith("a: {x: 9, y: z}  # n\nb: 1\nc:\n  - 4\n")


def test_updating_many_fields_reads_the_file_once(monkeypatch: pytest.MonkeyPatch) -> None:
    doc = YamlDoc("".join(f"f{n}: {{type: string}}\n" for n in range(50)))
    loads: list[str] = []
    real = YamlDoc._load
    monkeypatch.setattr(YamlDoc, "_load", lambda self, text: (loads.append(text), real(self, text)))
    doc.update({f"f{n}.type": "integer" for n in range(50)})
    assert len(loads) == 1 and doc.dump().count("integer") == 50


def test_byte_order_mark() -> None:
    text = "\ufeffa: 1\nc: {d: 1}\n"
    doc = YamlDoc(text)
    doc.set("b", [2])
    assert doc.dump() == text + "b:\n- 2\n"
    doc.delete("a")
    assert doc.dump() == "\ufeffc: {d: 1}\nb:\n- 2\n"
