from __future__ import annotations

import pytest

from det.runtime.masking import redact_patterns


@pytest.mark.parametrize(
    ("text", "expected"),
    [
        ("bad 'jane@example.com'", "bad '[redacted:suspected]'"),
        ("call +1 415 555 0100 now", "call [redacted:suspected] now"),
        ("from 10.0.0.12", "from [redacted:suspected]"),
        ("2026-01-01 10.0.0.12 failed", "2026-01-01 [redacted:suspected] failed"),
        ("2026-01-01 415-555-0100", "2026-01-01 [redacted:suspected]"),
        ("row 5 10.0.0.1 bad", "row 5 [redacted:suspected] bad"),
        ("ids 12345678 87654321 415-555-0100", "ids [redacted:suspected]"),
        ("phone 0123-45-6789", "phone [redacted:suspected]"),
        ("phone 2026-12-3112", "phone [redacted:suspected]"),
        ("dt=2026-01-01/10 at 2026-01-01T10:00:00+00:00", None),
        ("interval 2026-01-01 to 2026-01-02T00:00:00", None),
        ("HTTP 404 on page 12", None),
    ],
)
def test_redact_patterns(text: str, expected: str | None) -> None:
    assert redact_patterns(text) == (expected or text)
