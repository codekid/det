from __future__ import annotations

import importlib
import sys
from pathlib import Path
from typing import Any

import pytest

from det.errors import plugin_error
from det.runtime import registry
from det.runtime.coerce import coerce_record
from det.runtime.explain import explain_error, safe_error, sql_error
from det.sources.http import check_url
from det.sources.rest import rest_request


def _raised(fn: Any, *args: Any, wrap: bool = False) -> Exception:
    try:
        fn(*args)
    except Exception as exc:  # noqa: BLE001
        if not wrap:
            return exc
        wrapped = plugin_error(exc, plugin="acme.widgets", action="extract")
        wrapped.__cause__ = exc
        return wrapped
    raise AssertionError("did not raise")


@pytest.mark.parametrize(("value", "got"), [(True, "got bool"), ("", "got str"), (None, "None")])
def test_a_coerce_error_names_the_type_that_arrived(tmp_path: Path, value: Any, got: str) -> None:
    schema = {"properties": {"id": {"type": "integer"}}}
    assert got in safe_error(_raised(coerce_record, {"id": value}, schema), tmp_path, schema=schema)


def test_declared_fields_are_named_and_others_may_be_hidden(tmp_path: Path) -> None:
    schema = {"properties": {"population_2020": {"type": "integer"}}}
    exc = _raised(coerce_record, {"population_2020": "x"}, schema)
    assert safe_error(exc, tmp_path, schema=schema).startswith("population_2020 does not fit")
    assert safe_error(exc, tmp_path).startswith("<hidden> does not fit")
    drafted = explain_error(exc, tmp_path, schema=schema, names_reviewed=False)
    assert drafted["error"].startswith("<hidden>") and "2020" not in str(drafted)


@pytest.mark.parametrize(
    ("config", "expected"),
    [
        ({}, "source.overrides.base_url"),
        ({"base_url": "https://a.test", "path": "/a/{id}"}, "path_params['id']"),
        (
            {"base_url": "https://a.test", "path": "/a", "headers": {"Authorization": "x"}},
            "set auth_env instead",
        ),
    ],
)
def test_rest_setup_mistakes_say_what_to_fix(
    tmp_path: Path, config: dict[str, Any], expected: str
) -> None:
    exc = _raised(rest_request, config)
    assert isinstance(exc, ValueError) and expected in safe_error(exc, tmp_path)


def test_a_blocked_url_is_explained_but_not_quoted(tmp_path: Path) -> None:
    shown = safe_error(_raised(check_url, "http://10.0.0.1/jane", wrap=True), tmp_path)
    assert "address that isn't private" in shown and "jane" not in shown


def test_an_installed_plugin_is_not_trusted(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    package = tmp_path / "venv/site-packages/acme_det_plugin"
    package.mkdir(parents=True)
    (package / "__init__.py").write_text(
        "from pydantic import BaseModel, field_validator\n"
        "class Row(BaseModel):\n"
        "    a: str\n"
        "    @field_validator('a')\n"
        "    @classmethod\n"
        "    def check(cls, v):\n"
        "        raise ValueError(f'bad {v}')\n"
        "def read(who):\n"
        "    return Row(a=who)\n"
    )
    monkeypatch.syspath_prepend(str(package.parent))
    module = importlib.import_module("acme_det_plugin")
    monkeypatch.setitem(registry._SOURCE_REGISTRY, ("", "acme.installed"), module.read)
    shown = safe_error(_raised(module.read, "Jane Doe", wrap=True), tmp_path / "project")
    sys.modules.pop("acme_det_plugin")
    assert "Jane" not in shown and "acme_det_plugin/__init__.py:9: return Row(a=who)" in shown


def test_an_edited_plugin_shows_its_current_code(tmp_path: Path) -> None:
    path = tmp_path / "plug.py"
    for body in ("int(w)", "x = 1\n    float(w)"):
        path.write_text(f"def read(w):\n    {body}\n")
        scope: dict[str, Any] = {"__name__": "plug"}
        exec(compile(path.read_text(), str(path), "exec"), scope)  # noqa: S102
        shown = safe_error(_raised(scope["read"], "Jane"), tmp_path)
        assert body.split("\n    ")[-1] in shown and "Jane" not in shown


def test_sql_errors_hide_local_paths() -> None:
    text = 'IO Error: No files found that match the pattern "/Users/alice/x/y.parquet"'
    assert sql_error(text) == 'IO Error: No files found that match the pattern "<path>"'


def test_a_project_inside_the_python_prefix(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    root = tmp_path / "airflow"
    root.mkdir()
    path = root / "plug.py"
    path.write_text("import duckdb\ndef read(w):\n    duckdb.sql(f\"select '{w}' x '\")\n")
    scope: dict[str, Any] = {"__name__": "plug"}
    exec(compile(path.read_text(), str(path), "exec"), scope)  # noqa: S102
    monkeypatch.setattr(sys, "prefix", str(tmp_path))
    shown = safe_error(_raised(scope["read"], "Jane Doe"), root)
    assert "Jane" not in shown and "at plug.py:3" in shown


@pytest.mark.parametrize("args", [("Jane Doe", "https://a.test"), (10**30, "Jane"), (-5, "Jane")])
def test_an_unusual_os_error(tmp_path: Path, args: tuple[Any, ...]) -> None:
    def fail() -> None:
        raise OSError(*args)

    assert safe_error(_raised(fail), tmp_path).startswith("OSError")
    assert "Jane" not in str(explain_error(_raised(fail), tmp_path))


def test_a_failure_to_explain_is_not_an_error(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr("det.runtime.explain._where", lambda *_a, **_k: 1 / 0)
    assert safe_error(ValueError("Jane")) == "ValueError"
