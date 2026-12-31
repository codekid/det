"""The example records of a report: which there are, and that no value is left in them."""

from __future__ import annotations

from typing import Any

import pytest

from det.scout import _pages
from det.scout._pages import pages


def _shown(value: Any, marked: dict[tuple[str, ...], str] | None = None) -> Any:
    [page] = pages([[{"x": value}]], marked or {}, ended=False)
    return page["records"][0]["x"]


@pytest.mark.parametrize(
    ("sizes", "expected"),
    [
        ([], []),
        ([2], [("only", 2, 2, False)]),
        ([5, 1], [("first", 3, 5, False), ("last", 1, 1, True)]),
        ([5, 4, 3, 2], [("first", 3, 5, False), ("middle", 3, 3, False), ("last", 2, 2, True)]),
    ],
)
def test_which_pages(sizes: list[int], expected: list[tuple[str, int, int, bool]]) -> None:
    by_page = [[{"id": n} for n in range(size)] for size in sizes]
    found = pages(by_page, {}, ended=True)
    assert [(p["page"], len(p["records"]), p["of"], p["ended"]) for p in found] == expected
    assert not any(p["ended"] for p in pages(by_page, {}, ended=False))


@pytest.mark.parametrize(
    ("value", "shape"),
    [
        ("Ann Ødegård 42", "aaa aaaaaaa 99"),
        ("2026-12-29T10:00:00Z", "9999-99-99a99:99:99a"),
        ("https://acme.com/a?b=1", "aaaaa://aaaa.aaa/a?a=9"),
        (-12.5, "-99.9"),
        (True, "bool"),
        (None, None),
        ("", ""),
        ("★★★☆", "symbols"),
        ("$$$", "symbols"),
        ("-", "symbols"),
        ("😀 hi", "* aa"),
        ("€5", "*9"),
        ("東京", "aa"),
        ("★" + "x" * 80, "*" + "a" * 31 + "…(len=81)"),
        ("…(len=5)", "*(aaa=9)"),
        (["a", ["b1"]], ["a", ["a9"]]),
        ([1] * 7, ["9"] * 5 + ["(2 more)"]),
        ({"jane@example.com": 1}, {"<hidden>": "a name that looks like data"}),
    ],
)
def test_every_value_is_replaced(value: Any, shape: Any) -> None:
    assert _shown(value) == shape


def test_a_key_that_comes_back_has_no_shape(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr("det.logging._REDACT_VALUES", {"made-up-key-7d1e"})
    assert _shown("sent made-up-key-7d1e") == "[hidden]"
    assert _shown({"a": ["made-up-key-7d1e", "b1"]}) == {"a": ["[hidden]", "a9"]}


def test_personal_fields_show_no_shape() -> None:
    assert _shown("Ann", {("x",): "direct"}) == "[redacted:direct]"
    assert _shown([{"y": "Ann"}], {("x", "y"): "direct"}) == [{"y": "[redacted:direct]"}]


def test_a_page_that_is_too_long(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(_pages, "_MAX_CHARS", 50)
    [page] = pages([[{"text": "x" * 20}] * 3], {}, ended=False)
    assert len(page["records"]) == 1 and page["of"] == 3
    assert not pages([[{"one": "x" * 20, "two": "x" * 20}]], {}, ended=False)
