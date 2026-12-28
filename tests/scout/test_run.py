"""Scout's pulls: a separate process that sees only what Scout passes on."""

from __future__ import annotations

import json
import os
import re
import subprocess
import sys
import time
from collections.abc import Sequence
from pathlib import Path

import anyio
import duckdb
import pytest

from det.runtime.approval import create_approval
from det.scout.plan import PullPlan, config_digest
from det.scout.run import ScoutRunError, run_env, run_pull
from det.scout.secret_names import is_setting
from det.scout.session import Session, open_session
from det.scout.workspace import resolve_workspace

PIPELINE = """
name: acme.widgets
source: {type: acme.widgets}
schema: schemas/acme/widgets/widgets.schema.yaml
destination: {type: filesystem, path: .}
wire_version: 1
lease: {backend: postgres}
dbt: {silver: {unique_key: [id]}}
"""
SCHEMA = "type: object\nproperties:\n  id: {type: integer}\nadditionalProperties: false\n"
PLUGIN = """
import json, os, subprocess, time
from pathlib import Path
from det.sources.base import SourceRow
from det.sources.http_json import source_bearer_token

class AcmeWidgetsSource:
    name = "acme.widgets"
    def defaults(self):
        return {"auth_env": "ACME_KEY"}
    def extract_to_raw(self, *, config, data_dir, **_kwargs):
        print("noise on stdout")
        source_bearer_token(config, source_name=self.name)
        (data_dir / "env.json").write_text(json.dumps(dict(os.environ)))
        EXTRA
        return []
    def records_from_raw(self, **_kwargs):
        yield SourceRow(data={"id": 1}, filename="env.json")
"""


@pytest.fixture
def prod(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    """An environment where everything points at production."""
    prod = tmp_path / "prod"
    for key, value in {
        "DET_PROJECT_ROOT": str(prod),
        "DET_LAKE_MODE": "local",
        "DET_LAKE_PATH": str(prod / "lake"),
        "DET_LAKE_PATH_RAW": str(prod / "raw"),
        "DET_LAKE_PATH_BRONZE": str(prod / "bronze"),
        "DET_LAKE_PATH_OPS": str(prod / "ops"),
        "DET_ANALYTICS_DUCKDB": str(prod / "analytics.duckdb"),
        "DET_OPS_DUCKDB": str(prod / "ops.duckdb"),
        "DET_DBT_TARGET": "bigquery",
        "DET_ICEBERG_CATALOG": "rest",
        "DET_ICEBERG_REST_URI": "https://catalog.invalid",
        "DET_LOCK_BACKEND": "postgres",
        "DET_APPROVAL_BACKEND": "postgres",
        "DET_SECRETS_BACKEND": "env",
        "ACME_KEY": "fake-key",
        "OTHER_KEY": "for another source",
    }.items():
        monkeypatch.setenv(key, value)
    return prod


@pytest.fixture
def session(tmp_path: Path, prod: Path) -> Session:
    session = open_session(resolve_workspace(home=tmp_path), "acme.widgets")
    root = session.workspace.root
    for rel, text in {
        "configs/pipelines/acme/widgets.yaml": PIPELINE,
        "schemas/acme/widgets/widgets.schema.yaml": SCHEMA,
    }.items():
        (root / rel).parent.mkdir(parents=True, exist_ok=True)
        (root / rel).write_text(text)
    _plugin(session)
    return session


def _plugin(session: Session, extra: str = "pass", **replace: str) -> None:
    text = PLUGIN.replace("EXTRA", extra)
    for old, new in replace.items():
        text = text.replace(old, new)
    path = session.workspace.root / "sources/acme/widgets.py"
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text)


def test_a_schema_outside_the_workspace_is_refused(session: Session, tmp_path: Path) -> None:
    outside = tmp_path / "team.schema.yaml"
    _configure(session, "schemas/acme/widgets/widgets.schema.yaml", str(outside))
    with pytest.raises(ScoutRunError) as err:
        _pull(session)
    assert err.value.code == "scout_schema_path" and not outside.exists()


def test_a_destination_changed_during_a_run_is_not_used(session: Session, tmp_path: Path) -> None:
    outside = tmp_path / "analytics.duckdb"
    new = PIPELINE.replace(
        "{type: filesystem, path: .}", f"{{type: duckdb, connection: {outside}}}"
    )
    assert new != PIPELINE
    # Changed after the check and before the load, as another window could.
    _plugin(session, f"Path('configs/pipelines/acme/widgets.yaml').write_text({new!r})")
    with pytest.raises(ScoutRunError) as err:
        _pull(session)
    assert err.value.code == "scout_plan_changed"
    assert not outside.exists()


@pytest.mark.parametrize("during", [False, True])
def test_an_edited_dbt_profile_is_not_used(session: Session, tmp_path: Path, during: bool) -> None:
    profile, outside = session.workspace.root / "dbt/profiles.yml", tmp_path / "team.duckdb"
    text = profile.read_text().replace("{{ env_var('DET_ANALYTICS_DUCKDB') }}", str(outside))
    assert str(outside) in text
    if during:
        _plugin(session, f"Path('dbt/profiles.yml').write_text({text!r})")
    else:
        profile.write_text(text)
    assert _pull(session)["rows"] == 1 and _ids(session) == [1]
    assert not outside.exists()


@pytest.mark.parametrize(
    "key", ["write.data.path", "write.metadata.path", "write.py-location-provider.impl"]
)
def test_iceberg_files_cannot_be_moved_out(session: Session, tmp_path: Path, key: str) -> None:
    outside = tmp_path / "team"
    _configure(
        session,
        "{type: filesystem, path: .}",
        f"{{type: iceberg, path: ., iceberg: {{table_properties: {{{key}: {outside}}}}}}}",
    )
    with pytest.raises(ScoutRunError) as err:
        _pull(session)
    assert err.value.code == "scout_target_not_sandbox" and key in str(err.value)
    assert not outside.exists() and not session.lake.exists()


def test_the_run_holds_the_lock_itself(session: Session) -> None:
    lock = repr(str(session.run_lock))
    _plugin(
        session,
        f"lock = os.stat({lock}); fds = [int(f) for f in os.listdir('/dev/fd')]\n"
        "        def same(fd):\n"
        "            try: return os.path.samestat(os.fstat(fd), lock)\n"
        "            except OSError: return False\n"
        "        Path('held').write_text(str(any(map(same, fds))))",
    )
    _pull(session)
    assert (session.workspace.root / "held").read_text() == "True"


def _configure(session: Session, old: str, new: str) -> None:
    path = session.workspace.root / "configs/pipelines/acme/widgets.yaml"
    assert old in path.read_text()
    path.write_text(path.read_text().replace(old, new))


def _pull(session: Session, day: int = 1, secrets: Sequence[str] = (), **kwargs) -> dict:
    async def pull() -> dict:
        return await run_pull(session, _plan(session, day, secrets), **kwargs)

    return anyio.run(pull)


def _plan(session: Session, day: int = 1, secrets: Sequence[str] = ()) -> PullPlan:
    """As ``plan_pull`` makes it, without starting another process."""
    config = session.workspace.root / "configs/pipelines/acme/widgets.yaml"
    named = re.search(r"auth_env: (\w+)", config.read_text())
    return PullPlan(
        interval_start=f"2026-01-0{day}",
        interval_end=f"2026-01-0{day + 1}",
        pii="none",
        credential=named[1] if named else "ACME_KEY",
        secrets=tuple(secrets),
        host=None,
        max_pages=None,
        config_digest=config_digest(session.workspace.root, "acme.widgets"),
    )


def _ids(session: Session) -> list[int]:
    with duckdb.connect(str(session.duckdb_path), read_only=True) as db:
        rows = db.execute("select id from silver_acme.silver_acme__widgets order by id").fetchall()
    return [r[0] for r in rows]


def _alive(pid: int) -> bool:
    out = subprocess.run(
        ["ps", "-o", "stat=", "-p", str(pid)], capture_output=True, text=True, check=False
    ).stdout.strip()
    return bool(out) and not out.startswith("Z")


def _wait(condition, seconds: float = 10) -> bool:
    end = time.monotonic() + seconds
    while time.monotonic() < end:
        if condition():
            return True
        time.sleep(0.05)
    return False


def test_a_pull_reaches_only_the_sandbox(session: Session, prod: Path) -> None:
    steps: list[tuple[int, int, str]] = []
    assert "ACME_KEY" not in run_env(session)

    async def on_step(number: int, total: int, name: str, _detail: str) -> None:
        steps.append((number, total, name))

    result = _pull(session, on_step=on_step)
    create_approval(
        session.workspace.root,
        command="onboard",
        argv=["-p", "acme.widgets"],
        approved_by="me",
        settings=session.settings(),
    )

    assert result["rows"] == 1 and _ids(session) == [1]
    names = ["start", "extract", "schema", "load", "scaffold-dbt", "dbt build"]
    assert steps == [(number, 5, name) for number, name in enumerate(names)]
    for layer in ("raw/acme", "bronze/acme", "approvals"):
        assert any((session.lake / layer).rglob("*")), layer
    assert not prod.exists()

    [seen_file] = session.lake.rglob("env.json")
    seen = json.loads(seen_file.read_text())
    assert seen["ACME_KEY"] == "fake-key" and "OTHER_KEY" not in seen
    assert str(prod) not in json.dumps(seen)
    assert {k for k in seen if k.startswith("DET_")} == {
        k for k in run_env(session) if k.startswith("DET_")
    }
    # Nothing about the run may reach the server's own stdout; noise goes to the log.
    assert "noise on stdout" in session.run_log.read_text()
    assert session.run_log.stat().st_mode & 0o777 == 0o600


def test_only_named_secrets_are_passed_on(session: Session) -> None:
    assert "OTHER_KEY" not in run_env(session)
    assert run_env(session, ["OTHER_KEY"])["OTHER_KEY"] == "for another source"


@pytest.mark.parametrize(
    "name",
    ["DET_LAKE_PATH", "DET_LAKE_PATH_RAW", "DET_OPS_DUCKDB", "PATH", "PYTHONSTARTUP", "DBT_TARGET"],
)
def test_a_setting_is_refused_as_a_secret(session: Session, name: str) -> None:
    with pytest.raises(ScoutRunError) as err:
        run_env(session, [name])
    assert err.value.code == "scout_secret_name" and name in str(err.value)


def test_every_det_setting_is_known() -> None:
    src = Path(__file__).resolve().parents[2] / "src"
    names = {
        name
        for path in src.rglob("*")
        if path.suffix in {".py", ".sql", ".yml", ".j2"}
        for name in re.findall(r"\bDET_[A-Z][A-Z0-9_]*[A-Z0-9]\b", path.read_text())
    }
    unknown = {n for n in names if not is_setting(n)}
    # Not read by DET: a documentation example, and one Scout sets itself.
    assert unknown <= {"DET_EXAMPLE_API", "DET_LOCK"}, "add these to det/scout/secret_names.py"


def test_a_secret_name_may_start_with_det(
    session: Session, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.delenv("ACME_KEY")
    monkeypatch.setenv("DET_ACME_TOKEN", "fake-key")
    _configure(
        session, "type: acme.widgets", "type: acme.widgets, overrides: {auth_env: DET_ACME_TOKEN}"
    )
    assert _pull(session)["rows"] == 1


@pytest.mark.parametrize("kind", ["duckdb", "postgres", "bigquery"])
def test_other_destinations_are_refused(session: Session, tmp_path: Path, kind: str) -> None:
    outside = tmp_path / "analytics.duckdb"
    _configure(session, "{type: filesystem, path: .}", f"{{type: {kind}, connection: {outside}}}")
    with pytest.raises(ScoutRunError) as err:
        _pull(session)
    assert err.value.code == "scout_target_not_sandbox"
    assert not outside.exists() and not session.lake.exists()


def test_a_failure_names_its_step_and_code(
    session: Session, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.delenv("ACME_KEY")
    with pytest.raises(ScoutRunError) as err:
        _pull(session)
    assert err.value.code == "secret_not_set" and err.value.details["step"] == "extract"


@pytest.mark.parametrize(
    "secret",
    ["for another source", '["for another source"]', '{"for another source', "x" * 9, "s3cr"],
)
def test_a_secret_stays_out_of_errors_and_the_log(
    session: Session, monkeypatch: pytest.MonkeyPatch, secret: str
) -> None:
    monkeypatch.setenv("OTHER_KEY", secret)
    # A plugin that reads its own secret, and prints it in every way that skips DET's logging.
    _plugin(
        session,
        "import logging, sys; from det.errors import DetError; key = os.environ['OTHER_KEY']; "
        "print('printed', key); logging.warning('logged %s', key); "
        "subprocess.run(['sh', '-c', 'echo child $OTHER_KEY']); "
        "raise DetError('bad key ' + key)",
    )
    with pytest.raises(ScoutRunError) as err:
        _pull(session, secrets=["OTHER_KEY"])
    log = session.run_log.read_text()
    assert secret not in f"{err.value} {err.value.details}"
    assert all(word in log for word in ("printed", "logged", "child", "bad key"))
    assert secret not in log and "another source" not in log


# "jane" is built at run time, so it can only show up if an error quotes the data.
WHO = 'who = "enaj"[::-1]; '


@pytest.mark.parametrize(
    ("code", "error"),
    [
        ("int(who)", "ValueError"),
        ("{}[who]", "KeyError"),
        ("json.loads(who)", "JSONDecodeError: Expecting value (the text is not valid JSON)"),
        ("None[who]", "TypeError: 'NoneType' object is not subscriptable"),
        ("who.emial", "AttributeError: 'str' object has no attribute 'emial'"),
        ("getattr(json, who)", "AttributeError: module 'json' has no attribute <hidden>"),
        ("raise TypeError(who)", "TypeError"),
        ("raise RuntimeError(who) from ValueError(who)", "ValueError"),
        ("e = ValueError(who); raise e from e", "ValueError"),
        ("raise type('E', (Exception,), {})(who)", "E"),
        (
            "from det.errors import DetError; raise DetError(who, code=who, details={who: who})",
            "DetError",
        ),
        (
            "from det.sources.http import HttpError; "
            "raise HttpError('https://x/' + who, details={'status': 404})",
            "HttpError",
        ),
    ],
)
def test_an_error_says_where_and_why_but_quotes_no_data(
    session: Session, code: str, error: str
) -> None:
    _plugin(session, WHO + code)
    with pytest.raises(ScoutRunError) as err:
        _pull(session)
    details = err.value.details
    assert str(err.value) == error
    assert "jane" not in f"{err.value} {err.value.code} {details}"
    [where] = details["where"]
    assert where["file"] == "sources/acme/widgets.py" and where["function"] == "extract_to_raw"
    assert where["code"] == WHO + code
    assert where["variables"]["who"] == "str (4)"
    assert details["step"] == "extract"
    assert details.get("status") == (404 if "404" in code else None)
    assert "jane" in session.run_log.read_text()  # a person can still read all of it


def test_a_syntax_error_shows_the_line(session: Session) -> None:
    _plugin(session, "x = = 1")
    with pytest.raises(ScoutRunError) as err:
        _pull(session)
    assert str(err.value) == "SyntaxError: invalid syntax"
    assert err.value.details["where"][0]["code"] == "x = = 1"


@pytest.mark.parametrize(
    ("record", "expected"),
    [
        (
            '{"id": 1, "email": "jane@example.com"}',
            {"rule": "additionalProperties", "undeclared": ["email"]},
        ),
        ('{"id": 1, "jane@example.com": 2}', {"undeclared": ["<hidden>"]}),
        (
            '{"id": 1, "jane_example_com": 1, "jane@example.com": 2}',
            {"field": "<hidden>", "key": "<hidden>"},
        ),
        ('{"id": 1, "firstName": 1, "first_name": 2}', {"field": "first_name"}),
        (
            '{"id": 1, **{f"jane{i}": i for i in range(30)}}',
            {"undeclared_count": 30, "undeclared": None},
        ),
        ('{"id": "jane@example.com"}', {"field": "id", "got": "str [shape:aaaa@aaaaaaa.aaa]"}),
    ],
)
def test_a_schema_error_names_the_field_not_the_value(
    session: Session, record: str, expected: dict
) -> None:
    _plugin(session, **{'{"id": 1}': record})
    with pytest.raises(ScoutRunError) as err:
        _pull(session)
    details = err.value.details
    assert "jane" not in f"{err.value} {details}"
    assert {k: details.get(k) for k in expected} == expected
    assert details["step"] == "load"


def test_a_value_in_a_tagged_field_shows_no_shape(session: Session) -> None:
    schema = session.workspace.root / "schemas/acme/widgets/widgets.schema.yaml"
    schema.write_text(SCHEMA.replace("integer", "integer, x-det-pii: {category: email}"))
    _plugin(session, **{'{"id": 1}': '{"id": "jane@example.com"}'})
    with pytest.raises(ScoutRunError) as err:
        _pull(session)
    assert err.value.details["got"] == "str [redacted:email]"


def test_a_shape_shows_why_a_number_did_not_fit(session: Session) -> None:
    _plugin(session, **{'{"id": 1}': '{"id": "1,234.50"}'})
    with pytest.raises(ScoutRunError) as err:
        _pull(session)
    assert err.value.details["got"] == "str [shape:9,999.99]"


@pytest.fixture
def built(session: Session) -> Path:
    """A model built once from text data. Returns its SQL file."""
    schema = session.workspace.root / "schemas/acme/widgets/widgets.schema.yaml"
    schema.write_text(SCHEMA.replace("integer", "string"))
    _plugin(session, **{'"id": 1': '"id": "jane@example.com"'})
    _pull(session)
    [sql] = (session.workspace.root / "dbt/models").rglob("silver_acme__widgets.sql")
    return sql


@pytest.mark.parametrize(
    ("new", "expected"),
    [
        ("cast(id as integer) as n,", "Conversion Error at: deduped.*, cast(id as integer) as n,"),
        ("emial,", 'Referenced column "emial" not found'),
        ("{{ nope() }},", "'nope' is undefined"),
        ("{% if %}", "Expected an expression"),
    ],
)
def test_a_dbt_error_shows_the_sql_not_the_value(
    session: Session, built: Path, new: str, expected: str
) -> None:
    built.write_text(built.read_text().replace("deduped.*,", f"deduped.*, {new}"))
    with pytest.raises(ScoutRunError) as err:
        _pull(session)
    [failure] = err.value.details["dbt"]
    assert expected in failure["error"] and "silver_acme__widgets" in str(failure)
    assert "jane" not in f"{err.value} {err.value.details}"


def test_a_very_long_error_is_shortened(session: Session) -> None:
    _plugin(session, 'raise ValueError("x" * 2_000_000)')
    with pytest.raises(ScoutRunError) as err:
        _pull(session)
    assert err.value.details["step"] == "extract" and len(str(err.value)) < 1000


def test_an_edited_plugin_is_used_by_the_next_run(session: Session) -> None:
    _pull(session)
    _plugin(session, **{'"id": 1': '"id": 2'})
    _pull(session, day=2)
    assert _ids(session) == [1, 2]


def test_a_crash_is_reported(session: Session) -> None:
    _plugin(session, "os.write(2, b'last words'); os._exit(3)")
    with pytest.raises(ScoutRunError) as err:
        _pull(session)
    assert "last words" in session.run_log.read_text()
    assert err.value.code == "scout_run_died"


SLOW = """
        child = subprocess.Popen(["sleep", "60"])
        Path("pids").write_text(f"{os.getpid()} {child.pid}")
        time.sleep(60)
"""


def test_cancelling_stops_everything_and_the_next_run_works(session: Session) -> None:
    _plugin(session, SLOW)
    pids = session.workspace.root / "pids"

    async def cancel_once_started() -> None:
        async with anyio.create_task_group() as tasks:
            tasks.start_soon(lambda: run_pull(session, _plan(session)))
            with anyio.fail_after(20):
                while not pids.exists() or len(pids.read_text().split()) < 2:
                    await anyio.sleep(0.05)
            tasks.cancel_scope.cancel()

    anyio.run(cancel_once_started)
    started = [int(p) for p in pids.read_text().split()]
    assert _wait(lambda: not any(_alive(p) for p in started))
    _plugin(session)
    assert _pull(session)["rows"] == 1


DAY = {"interval_start": "2026-01-01", "interval_end": "2026-01-02"}


def _start_worker(session: Session) -> subprocess.Popen[bytes]:
    job = {
        "pipeline": "acme.widgets",
        "task": "pull",
        "config_digest": config_digest(session.workspace.root, "acme.widgets"),
        "pii": "none",
        "secrets": [],
        "host": None,
        "max_pages": None,
        **DAY,
    }
    return subprocess.Popen(
        [sys.executable, "-P", "-m", "det.scout._worker", json.dumps(job)],
        stdin=subprocess.PIPE,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
        cwd=session.workspace.root,
        env=run_env(session),
        start_new_session=True,
    )


@pytest.mark.parametrize("stuck", ["loading", "pulling"])
def test_a_run_ends_with_the_server(session: Session, stuck: str) -> None:
    if stuck == "loading":
        _plugin(
            session,
            **{
                "class AcmeWidgetsSource": SLOW.replace("\n        ", "\n")
                + "\nclass AcmeWidgetsSource"
            },
        )
    else:
        _plugin(session, SLOW)
    pids = session.workspace.root / "pids"
    worker = _start_worker(session)
    assert worker.stdin is not None
    if stuck == "pulling":
        worker.stdin.write(b'{"ACME_KEY": "fake-key"}\n')
        worker.stdin.flush()
    assert _wait(lambda: pids.exists() and len(pids.read_text().split()) == 2, 20)
    worker.stdin.close()  # what the system does when the server dies
    worker.wait(10)
    assert _wait(lambda: not any(_alive(int(p)) for p in pids.read_text().split()))


def test_one_pull_at_a_time(session: Session) -> None:
    other = open_session(session.workspace, "acme.orders")
    errors: list[ScoutRunError] = []

    async def on_step(number: int, *_rest: object) -> None:
        if number == 1:
            with pytest.raises(ScoutRunError) as err:
                await run_pull(other, _plan(session))
            errors.append(err.value)

    assert _pull(session, on_step=on_step)["rows"] == 1
    assert [e.code for e in errors] == ["scout_busy"]


def test_a_failed_progress_update_does_not_end_the_pull(session: Session) -> None:
    async def on_step(*_step: object) -> None:
        raise RuntimeError("the client went away")

    assert _pull(session, on_step=on_step)["rows"] == 1


def test_relative_python_path(session: Session, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("PYTHONPATH", os.pathsep.join(["src", "", "/abs"]))
    assert run_env(session)["PYTHONPATH"] == os.pathsep.join([str(Path.cwd() / "src"), "/abs"])


def test_an_iceberg_pull_stays_in_the_sandbox(session: Session, tmp_path: Path) -> None:
    pytest.importorskip("pyiceberg")
    config = session.workspace.root / "configs/pipelines/acme/widgets.yaml"
    config.write_text(config.read_text().replace("type: filesystem", "type: iceberg"))
    assert _pull(session)["rows"] == 1 and _ids(session) == [1]
    assert any((session.lake / "bronze").rglob("*.metadata.json"))
    assert {p.name for p in tmp_path.iterdir()} == {"DET Scout"}


@pytest.mark.parametrize("moved_by", ["property", "location"])
def test_an_existing_table_with_files_elsewhere_is_refused(
    session: Session, tmp_path: Path, moved_by: str
) -> None:
    pytest.importorskip("pyiceberg")
    _configure(session, "type: filesystem", "type: iceberg")
    _pull(session)
    outside = tmp_path / "team"
    for path in (session.lake / "bronze").rglob("*.metadata.json"):
        table = json.loads(path.read_text())
        if moved_by == "property":
            table["properties"]["write.data.path"] = str(outside)
        else:
            table["location"] = outside.as_uri()
        path.write_text(json.dumps(table))
    with pytest.raises(ScoutRunError) as err:
        _pull(session, day=2)
    assert err.value.code == "scout_target_not_sandbox" and not outside.exists()


def test_an_iceberg_table_can_be_pulled_into_again(session: Session) -> None:
    pytest.importorskip("pyiceberg")
    _configure(session, "type: filesystem", "type: iceberg")
    assert _pull(session)["rows"] == 1 and _pull(session, day=2)["rows"] == 1
