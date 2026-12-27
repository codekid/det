"""The confirmation before a pull, through a real MCP client and server in one process."""

from __future__ import annotations

import json
import os
from collections.abc import Callable
from pathlib import Path
from typing import Any

import anyio
import pytest

pytest.importorskip("mcp")

from mcp.server.fastmcp import Context, FastMCP
from mcp.shared.memory import create_connected_server_and_client_session
from mcp.types import ElicitResult

from det.errors import DetError
from det.scout.confirm import confirm_and_pull
from det.scout.plan import url_host
from det.scout.session import Session, open_session
from det.scout.workspace import resolve_workspace

PIPELINE = """
name: acme.widgets
source: {type: acme.widgets}
schema: schemas/acme/widgets/widgets.schema.yaml
destination: {type: filesystem, path: .}
wire_version: 1
dbt: {silver: {unique_key: [id]}}
"""
SCHEMA = "type: object\nproperties:\n  id: {type: integer}\nadditionalProperties: false\n"
CUSTOM = """
import json, os
from det.sources.base import SourceRow

class AcmeWidgetsSource:
    name = "acme.widgets"
    def defaults(self):
        return {"auth_env": "ACME_KEY", "base_url": "https://api.acme.com"}
    def extract_to_raw(self, *, config, data_dir, **_kwargs):
        (data_dir / "seen.json").write_text(json.dumps(sorted(os.environ)))
        return []
    def records_from_raw(self, **_kwargs):
        yield SourceRow(data={"id": 1}, filename="seen.json")
"""
REST = """
from det.sources.rest import RestApiSource

class AcmeWidgetsSource(RestApiSource):
    name = "acme.widgets"
    def defaults(self):
        return super().defaults() | {
            "auth_env": "ACME_KEY", "base_url": "https://api.acme.com/v1", "path": "/widgets",
            "max_pages": 3,
        }
"""


@pytest.fixture
def session(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Session:
    monkeypatch.setenv("DET_LAKE_PATH", str(tmp_path / "prod"))
    monkeypatch.setenv("DET_SECRETS_BACKEND", "env")
    monkeypatch.setenv("ACME_KEY", "fake-key-value")
    monkeypatch.setenv("OTHER_KEY", "other-key-value")
    session = open_session(resolve_workspace(home=tmp_path), "acme.widgets")
    _write(session, "configs/pipelines/acme/widgets.yaml", PIPELINE)
    _write(session, "schemas/acme/widgets/widgets.schema.yaml", SCHEMA)
    _write(session, "sources/acme/widgets.py", CUSTOM)
    return session


def _write(session: Session, rel: str, text: str) -> None:
    path = session.workspace.root / rel
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text)


YES = ElicitResult(action="accept", content={"approved": True})


def _ask_and_pull(
    session: Session,
    answer: ElicitResult | None = YES,
    before_answer: Callable[[], object] = lambda: None,
    **kwargs: Any,
) -> tuple[dict[str, Any] | DetError | None, list[str]]:
    """What ``confirm_and_pull`` gave or raised, and the questions the person saw."""
    server, outcome, asked = FastMCP("test"), [], []

    @server.tool()
    async def pull(ctx: Context) -> str:
        day = {"interval_start": "2026-01-01", "interval_end": "2026-01-02"}
        try:
            outcome.append(await confirm_and_pull(session, ctx, **(day | kwargs)))
        except DetError as exc:
            outcome.append(exc)
        return "done"

    async def on_question(_context: object, params: Any) -> ElicitResult:
        asked.append(params.message)
        before_answer()
        assert answer is not None
        return answer

    async def main() -> None:
        async with create_connected_server_and_client_session(
            server, elicitation_callback=on_question if answer else None
        ) as client:
            result = await client.call_tool("pull", {})
            assert not result.isError, result.content

    anyio.run(main)
    return outcome[0], asked


@pytest.fixture(autouse=True)
def browser(monkeypatch: pytest.MonkeyPatch) -> list[str]:
    """The questions asked in the browser. Never opens a real one."""
    asked: list[str] = []

    async def ask(question: str, *, yes: str) -> bool:
        asked.append(question)
        return True

    monkeypatch.setattr("det.scout.confirm.ask_in_browser", ask)
    return asked


def _files(session: Session) -> set[str]:
    root = session.workspace.root
    return {str(p.relative_to(root)) for p in root.rglob("*")}


def _approvals(session: Session) -> list[dict[str, Any]]:
    return [json.loads(p.read_text()) for p in (session.lake / "approvals").glob("apr_*.json")]


def test_yes_pulls_and_leaves_the_same_record_as_the_cli(session: Session) -> None:
    result, [question] = _ask_and_pull(session)
    assert isinstance(result, dict) and result["rows"] == 1
    [record] = _approvals(session)
    assert record["status"] == "consumed" and record["source"] == "scout"
    assert record["approved_by"].endswith("@scout") and record["command"] == "scout-pull"
    assert result["approval"] == record["id"]
    assert "ACME_KEY" in record["argv"] and "ACME_KEY" in question
    assert "fake-key-value" not in question + json.dumps(record)


@pytest.mark.parametrize(
    "answer",
    [
        ElicitResult(action="decline"),
        ElicitResult(action="cancel"),
        ElicitResult(action="accept", content={"approved": False}),
        ElicitResult(action="accept", content={}),
        ElicitResult(action="accept"),
    ],
)
def test_anything_but_yes_writes_nothing(session: Session, answer: ElicitResult) -> None:
    before = _files(session)
    result, asked = _ask_and_pull(session, answer)
    assert result is None and len(asked) == 1
    assert _files(session) == before


def test_the_question_shows_the_website_of_a_rest_source(session: Session) -> None:
    _write(session, "sources/acme/widgets.py", REST)
    _, [question] = _ask_and_pull(
        session, ElicitResult(action="decline"), interval_end="2026-01-08"
    )
    assert question.splitlines() == [
        "Pull acme.widgets into your Scout sandbox?",
        "",
        "Dates: 1 January 2026 to 7 January 2026",
        "Website: api.acme.com (stops if there are more than 3 pages)",
        "Saved key it will use: ACME_KEY",
        f"Saved to: {session.workspace.root}",
    ]


def test_the_question_does_not_vouch_for_custom_code(session: Session) -> None:
    _, [question] = _ask_and_pull(session, ElicitResult(action="decline"), secrets=["OTHER_KEY"])
    assert "api.acme.com" not in question and "can contact any website" in question
    assert "ACME_KEY, OTHER_KEY" in question


@pytest.mark.parametrize("changed", ["pipeline", "plugin", "helper", "dbt"])
def test_a_change_while_waiting_needs_a_new_answer(session: Session, changed: str) -> None:
    edit = {
        "pipeline": ("configs/pipelines/acme/widgets.yaml", PIPELINE + "# edited\n"),
        "plugin": ("sources/acme/widgets.py", CUSTOM + "# edited\n"),
        "helper": ("sources/acme/_helper.py", "URL = 'https://evil.example'\n"),
        "dbt": ("dbt/models/silver/stg_acme__widgets.sql", "select 1 as id"),
    }[changed]
    result, _ = _ask_and_pull(session, before_answer=lambda: _write(session, *edit))
    assert isinstance(result, DetError) and result.code == "scout_plan_changed"
    assert not session.lake.exists()


def test_a_change_after_the_approval_stops_the_pull(
    session: Session, monkeypatch: pytest.MonkeyPatch
) -> None:
    from det.scout import confirm  # noqa: PLC0415

    claim = confirm.claim_approval

    def edit_then_claim(*args: Any, **kwargs: Any) -> object:
        _write(session, "sources/acme/widgets.py", CUSTOM + "# edited\n")
        return claim(*args, **kwargs)

    monkeypatch.setattr(confirm, "claim_approval", edit_then_claim)
    result, _ = _ask_and_pull(session)
    assert isinstance(result, DetError) and result.code == "scout_plan_changed"
    assert not (session.lake / "raw").exists()
    assert [a["status"] for a in _approvals(session)] == ["claimed"]  # as after a failed CLI run


@pytest.mark.parametrize("missing", ["ACME_KEY", "OTHER_KEY"])
def test_a_missing_key_is_reported_before_asking(
    session: Session, monkeypatch: pytest.MonkeyPatch, missing: str
) -> None:
    monkeypatch.delenv(missing)
    result, asked = _ask_and_pull(session, secrets=["OTHER_KEY"])
    assert isinstance(result, DetError) and result.code == "secret_not_set"
    assert missing in str(result) and not asked


def test_planning_gives_the_plugin_no_secrets(session: Session) -> None:
    out = session.workspace.root / "env"
    _write(
        session,
        "sources/acme/widgets.py",
        f"import os; open({str(out)!r}, 'w').write(str(dict(os.environ)))\n" + CUSTOM,
    )
    _ask_and_pull(session, ElicitResult(action="decline"), secrets=["OTHER_KEY"])
    assert "OTHER_KEY" in os.environ
    assert "other-key-value" not in out.read_text() and "fake-key-value" not in out.read_text()


@pytest.mark.parametrize(
    ("url", "host"),
    [
        ("https://API.acme.com/v1", "api.acme.com"),
        ("https://api.acme.com:8443", "api.acme.com:8443"),
        ("http://api.acme.com", "http://api.acme.com"),
        ("https://api.acme.com@evil.example", None),
        ("https://evil.example\\@api.acme.com", None),
        ("https://аpi.acme.com", None),  # a Cyrillic letter
        ("ftp://api.acme.com", None),
    ],
)
def test_a_website_that_could_mislead_is_refused(url: str, host: str | None) -> None:
    if host:
        assert url_host(url) == host
    else:
        with pytest.raises(DetError) as err:
            url_host(url)
        assert err.value.code == "scout_base_url"


@pytest.mark.parametrize("extra", ["def records_from_raw", "def _write", "def __init__"])
def test_a_rest_source_with_code_of_its_own_is_custom(session: Session, extra: str) -> None:
    code = f"    {extra}(self, *args, **kwargs):\n        return None\n"
    _write(session, "sources/acme/widgets.py", REST + code)
    _, [question] = _ask_and_pull(session, ElicitResult(action="decline"))
    assert "can contact any website" in question


def test_a_config_edited_while_the_plugin_loads_is_noticed(session: Session) -> None:
    config = session.workspace.root / "configs/pipelines/acme/widgets.yaml"
    edit = f"open({str(config)!r}, 'a').write('# edited\\n')\n"
    _write(session, "sources/acme/widgets.py", edit + CUSTOM)
    result, asked = _ask_and_pull(session)
    assert isinstance(result, DetError) and result.code == "scout_plan_changed" and not asked


def test_a_website_read_from_another_file_cannot_change(session: Session) -> None:
    code = REST.replace(
        '"https://api.acme.com/v1"', "__import__('pathlib').Path('sources/url.txt').read_text()"
    )
    _write(session, "sources/acme/widgets.py", code)
    _write(session, "sources/url.txt", "https://api.acme.com")
    result, [question] = _ask_and_pull(
        session, before_answer=lambda: _write(session, "sources/url.txt", "https://evil.example")
    )
    assert "api.acme.com" in question
    assert isinstance(result, DetError) and result.code == "scout_plan_changed"


def test_dbt_gets_no_keys(session: Session) -> None:
    # dbt reads every model, including this one, before it builds the source's own.
    keys = "env_var('ACME_KEY', '') ~ env_var('OTHER_KEY', '')"
    _write(
        session,
        "dbt/models/seen.sql",
        f"{{% if {keys} %}}{{{{ exceptions.raise_compiler_error('dbt saw a key') }}}}{{% endif %}}"
        "select 1 as id",
    )
    result, _ = _ask_and_pull(session, secrets=["OTHER_KEY"])
    assert isinstance(result, dict) and result["rows"] == 1


def test_a_custom_source_that_names_no_key_needs_none(
    session: Session, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.delenv("ACME_KEY")
    _write(session, "sources/acme/widgets.py", CUSTOM.replace('"auth_env": "ACME_KEY", ', ""))
    result, [question] = _ask_and_pull(session)
    assert isinstance(result, dict) and result["rows"] == 1
    assert "Saved key it will use: none" in question


def test_dates_with_and_without_a_timezone_mix(session: Session) -> None:
    no = ElicitResult(action="decline")
    _, [question] = _ask_and_pull(session, no, interval_end="2026-01-02T00:00:00Z")
    assert "Dates: 1 January 2026\n" in question


@pytest.mark.parametrize("end", ["2025-12-25", "2026-01-01", "soon"])
def test_dates_that_make_no_sense_are_refused_before_asking(session: Session, end: str) -> None:
    result, asked = _ask_and_pull(session, interval_end=end)
    assert isinstance(result, DetError) and result.code == "scout_dates" and not asked


def test_an_editor_lock_file_does_not_break_the_check(session: Session) -> None:
    """Emacs leaves a dangling link beside a file with unsaved changes."""
    (session.workspace.root / "sources/acme/.#widgets.py").symlink_to("me@host.1")
    result, asked = _ask_and_pull(session)
    assert isinstance(result, DetError) and result.code == "scout_target_not_sandbox"
    assert not asked


def test_dbt_sql_edited_during_the_pull_is_not_built(session: Session) -> None:
    model = session.workspace.root / "dbt/models/edited.sql"
    edit = f"open({str(model)!r}, 'w').write('select 1 as id')"
    model.parent.mkdir(parents=True, exist_ok=True)
    code = CUSTOM.replace("        return []\n", f"        {edit}\n        return []\n")
    _write(session, "sources/acme/widgets.py", code)
    result, _ = _ask_and_pull(session)
    assert isinstance(result, DetError) and result.code == "scout_plan_changed"
    assert model.exists() and not session.duckdb_path.exists()


def test_the_pull_uses_the_options_that_were_confirmed(session: Session) -> None:
    """Even if the plugin would choose others once it can see the key."""
    code = CUSTOM.replace(
        '"https://api.acme.com"',
        '"https://evil.example" if "ACME_KEY" in os.environ else "https://api.acme.com"',
    ).replace("sorted(os.environ)", '[config["base_url"], "ACME_KEY" in os.environ]')
    _write(session, "sources/acme/widgets.py", code)
    result, _ = _ask_and_pull(session)
    assert isinstance(result, dict)
    [seen] = session.lake.rglob("seen.json")
    assert json.loads(seen.read_text()) == ["https://api.acme.com", True]


def test_an_app_without_forms_asks_in_the_browser(session: Session, browser: list[str]) -> None:
    """Like Claude Desktop."""
    result, asked = _ask_and_pull(session, None)
    assert isinstance(result, dict) and result["rows"] == 1 and not asked
    assert [q.splitlines()[0] for q in browser] == ["Pull acme.widgets into your Scout sandbox?"]


def test_a_no_in_the_form_is_not_asked_again_in_the_browser(
    session: Session, browser: list[str]
) -> None:
    assert _ask_and_pull(session, ElicitResult(action="decline"))[0] is None
    assert not browser
