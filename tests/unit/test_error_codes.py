"""Stable error codes on DET failures (``det.errors.error_code``)."""

from __future__ import annotations

import pickle

import pytest
import requests

from det.errors import DetError, DetPluginError, error_code, error_details, plugin_error
from det.runtime.coerce import CoerceError
from det.runtime.lease import LeaseHeldError
from det.runtime.naming import BronzeNamingConfig, NamingCollisionError, apply_naming
from det.runtime.secrets import SecretNotSetError
from det.scaffold.onboard import EmptyResponseError
from det.sources.http import HttpError, _RetryableStatus, _status_error
from det.sources.http_json import PageCapError, paginate_capped
from det.validation.jsonschema_validator import SchemaValidationError


def _http_error(status: int) -> requests.HTTPError:
    response = requests.Response()
    response.status_code = status
    return requests.HTTPError(f"{status}", response=response)


def test_naming_collision_code_and_details():
    with pytest.raises(NamingCollisionError) as info:
        apply_naming({"aB": 1, "a_b": 2}, BronzeNamingConfig())
    assert isinstance(info.value, ValueError)
    assert error_code(info.value) == "naming_collision"
    assert error_details(info.value)["column"] == "a_b"


def test_page_cap_code_and_details():
    with pytest.raises(PageCapError) as info:
        list(paginate_capped(range(5), max_pages=2, source_name="demo"))
    assert isinstance(info.value, RuntimeError)
    assert error_code(info.value) == "page_cap_reached"
    assert error_details(info.value) == {"max_pages": 2, "source": "demo"}


@pytest.mark.parametrize(
    ("exc", "code"),
    [
        (EmptyResponseError("none"), "empty_response"),
        (SchemaValidationError("bad"), "schema_violation"),
        (CoerceError("bad"), "schema_violation"),
        (LeaseHeldError("busy"), "lease_held"),
        (SecretNotSetError("missing"), "secret_not_set"),
        (HttpError("plain http", code="http_insecure"), "http_insecure"),
        (_http_error(401), "auth_rejected"),
        (_http_error(403), "auth_rejected"),
        (_http_error(429), "rate_limited"),
        (_http_error(500), None),
        (DetError("plain"), None),
        (ValueError("plain"), None),
    ],
)
def test_codes(exc, code):
    assert error_code(exc) == code


def test_retry_exhaustion_on_429_is_rate_limited():
    exc = _status_error("https://x", _RetryableStatus(429))
    assert error_code(exc) == "rate_limited"
    assert error_details(exc) == {"status": 429}
    assert error_code(_status_error("https://x", _RetryableStatus(503))) is None


def test_code_found_through_plugin_wrapping():
    try:
        try:
            raise _http_error(401)
        except requests.HTTPError as inner:
            raise plugin_error(inner, plugin="demo", action="extract") from inner
    except DetPluginError as outer:
        assert error_code(outer) == "auth_rejected"


def test_implicit_context_is_not_a_cause():
    try:
        try:
            raise _http_error(429)
        except requests.HTTPError:
            raise DetError("unrelated cleanup failure")  # noqa: B904
    except DetError as exc:
        assert error_code(exc) is None


def test_instance_code_overrides_and_pickles():
    exc = DetError("x", code="custom", details={"k": 1})
    clone = pickle.loads(pickle.dumps(exc))  # noqa: S301 - round-trip of our own object
    assert (clone.code, clone.details, str(clone)) == ("custom", {"k": 1}, "x")
    assert DetError("y").code is None
