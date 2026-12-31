"""A few records from the first, a middle and the last page of a sample, for the report.

Those files leave this computer, so no value is kept, whatever the person agreed to show here:
each becomes its shape, and symbols that say something themselves (★★★) go too.
"""

from __future__ import annotations

import json
import re
from collections.abc import Mapping, Sequence
from typing import Any

from det.scout._look import HIDDEN_KEY
from det.scout._sample import Path_, _Writer

_MAX_RECORDS = 3  # of each page
_MAX_CHARS = 30_000  # of each page
_LENGTH = re.compile(r"…\(len=\d+\)$")  # what a long shape ends with
# Those that show how a date, amount, address or link is written.
_ODD = re.compile(r"[^a9\s.,:;/@_+()%&=?-]")


class _Strict(_Writer):
    def shape(self, value: Any) -> str:
        text = super().shape(value)
        if isinstance(value, bool) or text == HIDDEN_KEY:
            return text
        length = found[0] if (found := _LENGTH.search(text)) else ""
        text = text.removesuffix(length)
        if "a" not in text and "9" not in text:
            return "symbols"
        return _ODD.sub("*", text) + length


def pages(
    by_page: Sequence[Sequence[dict[str, Any]]], marked: Mapping[Path_, str], *, ended: bool
) -> list[dict[str, Any]]:
    """*by_page*: the records of each page that had any.

    *ended*: whether the last one is known to be the last there is.
    """
    writer = _Strict(marked, (), ())
    count = len(by_page)
    chosen = {"only": 0} if count == 1 else {"first": 0, "middle": count // 2, "last": count - 1}
    if count < 3:
        chosen.pop("middle", None)
    found: list[dict[str, Any]] = []
    for page, number in chosen.items() if count else ():
        shown: list[Any] = []
        room = _MAX_CHARS
        for record in by_page[number][:_MAX_RECORDS]:
            written = writer.write(record, (), ())
            room -= len(json.dumps(written, ensure_ascii=False))
            if room < 0:
                break
            shown.append(written)
        if shown:
            about = {"page": page, "of": len(by_page[number]), "ended": page == "last" and ended}
            found.append(about | {"records": shown})
    return found
