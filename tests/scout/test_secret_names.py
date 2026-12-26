"""Which parts of a secret get masked."""

from __future__ import annotations

from collections.abc import Iterator

import pytest

from det.logging import clear_secret_values, scrub_secrets
from det.scout.secret_names import hide_value


@pytest.fixture(autouse=True)
def _clean() -> Iterator[None]:
    clear_secret_values()
    yield
    clear_secret_values()


@pytest.mark.parametrize(
    ("secret", "printed"),
    [
        ("s3cr", "s3cr"),
        ('{"password": "s3cr"}', "s3cr"),
        ('{"db": {"api_key": "s3cr"}}', "s3cr"),
        ('{"tokens": ["s3cr"]}', "s3cr"),
        ('["s3cr"]', "s3cr"),
        ("first-line\ns3cr\n", "s3cr"),
        ('{"password": "a\\ns3cr"}', "s3cr"),
        ('s3"cr', 's3\\"cr'),
    ],
)
def test_short_secrets_are_masked(secret: str, printed: str) -> None:
    hide_value(secret)
    assert scrub_secrets(f"sent {printed} ok") == "sent *** ok"


def test_ordinary_words_beside_a_secret_stay_readable() -> None:
    hide_value('{"scheme": "http", "password": "s3cr", "user": "service-account"}')
    text = scrub_secrets("http s3cr service-account")
    assert text == "http *** ***"


def test_a_short_secret_does_not_break_up_a_longer_one() -> None:
    hide_value("abcd")
    hide_value("abcd-efgh-1234")
    assert scrub_secrets("key abcd-efgh-1234") == "key ***"
